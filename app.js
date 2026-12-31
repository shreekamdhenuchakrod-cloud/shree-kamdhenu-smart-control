/* ──────────────────────────────────────────────────────────────────────────
   Shree Kamdhenu Smart Control — Application & Tasmota MQTT Controller
   Broker: wss://mqtt.flespi.io:443 (MQTT 3.1.1 over TLS WebSockets)
   Full topic pattern: %prefix%/%topic%/
   Safety guarantees:
     - Token stored only in localStorage, masked in UI, never hardcoded or logged
     - clean: true, queueQoSZero: false, retain: false on all commands
     - Confirm-only state display with strict 5-second command timeout
     - Pending commands cancelled immediately on disconnect (never retried)
   ────────────────────────────────────────────────────────────────────────── */
(function () {
  'use strict';

  var BROKER_URL = 'wss://mqtt.flespi.io:443';
  var PUBLIC_APP_URL = 'https://shreekamdhenuchakrod-cloud.github.io/shree-kamdhenu-smart-control/';
  var APP_VERSION = '1.4.1';
  var COMMAND_TIMEOUT_MS = 5000;
  var WIFI_SCAN_TIMEOUT_MS = 18000;
  var VALID_CHANNELS = ['POWER', 'POWER1', 'POWER2', 'POWER3', 'POWER4'];
  var DAY_LABELS_EN = ['Sun', 'Mon', 'Tue', 'Wed', 'Thu', 'Fri', 'Sat'];
  var DAY_LABELS_HI = ['रवि', 'सोम', 'मंगल', 'बुध', 'गुरु', 'शुक्र', 'शनि'];
  var STORAGE_KEYS = {
    token: 'sksc_flespi_token',
    devices: 'sksc_devices_v1',
    clientId: 'sksc_client_id_v1',
    theme: 'sksc_theme_v1',
    lang: 'sksc_lang_v1',
  };

  var DEFAULT_DEVICE = {
    id: 'default-relay-1',
    name: 'Relay 1',
    topic: 'tasmota_1EF64A',
    channel: 'POWER',
    confirmBeforeSwitch: false,
  };

  // App state
  var state = {
    screen: 'home',
    lang: 'en',
    theme: 'light',
    clientId: '',
    token: '',
    devices: [],
    /** Per-device runtime map keyed by device.id */
    runtime: {},
    /**
     * connectionStatus values:
     * 'no_token' | 'no_internet' | 'connecting' | 'connected' |
     * 'reconnecting' | 'auth_error' | 'disconnected'
     */
    connectionStatus: 'no_token',
    mqttClient: null,
    subscribedTopics: new Set(),
    deferredInstallPrompt: null,
    modalAction: null,
    toastTimer: null,
    clockTimer: null,
    waitingWorker: null,
    swReloading: false,
    selectedTimerDeviceId: '',
    selectedWifiDeviceId: '',
    timerDays: ['1', '1', '1', '1', '1', '1', '1'],
    timerRepeat: 1,
    timerPollTimers: [],
    runtimeErrorCount: 0,
    lastDiagResults: [],
    lastShareLink: '',
    lastShareCode: '',
  };

  // ── Translation helper ──────────────────────────────────────────────────
  function t(key, vars) {
    var dict = window.KAMDHENU_I18N || {};
    var langPack = dict[state.lang] || dict.en || {};
    var str = langPack[key] !== undefined ? langPack[key] : (dict.en && dict.en[key]) || key;
    if (vars) {
      Object.keys(vars).forEach(function (k) {
        str = str.replace(new RegExp('\\{' + k + '\\}', 'g'), String(vars[k]));
      });
    }
    return str;
  }

  // ── Storage helpers (no token logging) ──────────────────────────────────
  function readStorage(key) {
    try {
      return window.localStorage.getItem(key);
    } catch (_) {
      return null;
    }
  }

  function writeStorage(key, value) {
    try {
      window.localStorage.setItem(key, value);
    } catch (_) {
      // Ignore quota / private mode failures gracefully
    }
  }

  function removeStorage(key) {
    try {
      window.localStorage.removeItem(key);
    } catch (_) {
      // Ignore
    }
  }

  function generateClientId() {
    var hex = '';
    if (window.crypto && typeof window.crypto.getRandomValues === 'function') {
      var bytes = new Uint8Array(6);
      window.crypto.getRandomValues(bytes);
      hex = Array.from(bytes, function (b) {
        return b.toString(16).padStart(2, '0');
      }).join('');
    } else {
      hex = Math.random().toString(16).slice(2, 14).padEnd(12, '0');
    }
    return 'kamdhenu-' + hex;
  }

  function loadInitialState() {
    // Unique random clientId per phone (persisted once generated)
    var savedId = readStorage(STORAGE_KEYS.clientId);
    if (!savedId) {
      savedId = generateClientId();
      writeStorage(STORAGE_KEYS.clientId, savedId);
    }
    state.clientId = savedId;

    // Saved token (never hardcoded, never logged)
    state.token = (readStorage(STORAGE_KEYS.token) || '').trim();

    // Language preference
    var savedLang = readStorage(STORAGE_KEYS.lang);
    state.lang = savedLang === 'hi' || savedLang === 'en' ? savedLang : 'en';

    // Theme preference
    var savedTheme = readStorage(STORAGE_KEYS.theme);
    if (savedTheme === 'light' || savedTheme === 'dark') {
      state.theme = savedTheme;
    } else if (window.matchMedia && window.matchMedia('(prefers-color-scheme: dark)').matches) {
      state.theme = 'dark';
    } else {
      state.theme = 'light';
    }

    // Devices list (default Relay 1 / tasmota_1EF64A)
    var rawDevices = readStorage(STORAGE_KEYS.devices);
    if (rawDevices === null) {
      state.devices = [Object.assign({}, DEFAULT_DEVICE)];
      saveDevices();
    } else {
      try {
        var parsed = JSON.parse(rawDevices);
        if (Array.isArray(parsed)) {
          state.devices = parsed
            .filter(function (d) {
              return d && typeof d.id === 'string' && typeof d.name === 'string' && typeof d.topic === 'string';
            })
            .map(function (d) {
              return {
                id: d.id,
                name: d.name.trim(),
                topic: d.topic.trim(),
                channel: normalizeChannel(d.channel),
                confirmBeforeSwitch: Boolean(d.confirmBeforeSwitch),
              };
            });
        } else {
          state.devices = [Object.assign({}, DEFAULT_DEVICE)];
        }
      } catch (_) {
        state.devices = [Object.assign({}, DEFAULT_DEVICE)];
      }
    }

    state.devices.forEach(ensureRuntime);
    if (state.devices.length > 0) {
      state.selectedTimerDeviceId = state.devices[0].id;
      state.selectedWifiDeviceId = state.devices[0].id;
    }
  }

  function normalizeChannel(ch) {
    var upper = String(ch || 'POWER').trim().toUpperCase();
    return VALID_CHANNELS.indexOf(upper) !== -1 ? upper : 'POWER';
  }

  function saveDevices() {
    writeStorage(STORAGE_KEYS.devices, JSON.stringify(state.devices));
  }

  function ensureRuntime(device) {
    if (!state.runtime[device.id]) {
      state.runtime[device.id] = {
        /** 'unknown' | 'online' | 'offline' */
        lwt: 'unknown',
        /** null | 'ON' | 'OFF' */
        power: null,
        /** boolean while waiting for relay confirmation */
        loading: false,
        /** expected target while waiting ('ON' | 'OFF' | null) */
        pendingTarget: null,
        /** timeout handle for 5s wait */
        pendingTimer: null,
        /** last confirmed update timestamp (ms) */
        lastUpdated: null,
        /** error string shown on card */
        error: null,
        /** transient flash animation flag */
        justConfirmed: false,
        /** Hardware timers state (Tasmota Timer1..Timer16) */
        timersEnabled: null,
        deviceTime: null,
        timers: {},
        timerError: null,
        timerPendingCount: 0,
        timerPendingTimer: null,
        /** Wi-Fi status & scan results (no passwords ever stored!) */
        wifi: {
          ssid: null,
          rssi: null,
          signal: null,
          ip: null,
          channel: null,
        },
        wifiScan: {
          scanning: false,
          results: [],
          error: null,
          timer: null,
        },
      };
    }
    return state.runtime[device.id];
  }

  function channelToOutputNumber(channel) {
    var ch = normalizeChannel(channel);
    if (ch === 'POWER2') return 2;
    if (ch === 'POWER3') return 3;
    if (ch === 'POWER4') return 4;
    return 1;
  }

  function getDeviceById(id) {
    return state.devices.find(function (d) {
      return d.id === id;
    }) || null;
  }

  function ensureSelectedDevices() {
    if (!getDeviceById(state.selectedTimerDeviceId)) {
      state.selectedTimerDeviceId = state.devices[0] ? state.devices[0].id : '';
    }
    if (!getDeviceById(state.selectedWifiDeviceId)) {
      state.selectedWifiDeviceId = state.devices[0] ? state.devices[0].id : '';
    }
  }

  function clearPendingForDevice(rt, errorMessage) {
    if (rt.pendingTimer) {
      window.clearTimeout(rt.pendingTimer);
      rt.pendingTimer = null;
    }
    var wasLoading = rt.loading;
    rt.loading = false;
    rt.pendingTarget = null;
    if (wasLoading && errorMessage) {
      rt.error = errorMessage;
    }
  }

  function clearAllPending(errorMessage) {
    state.timerPollTimers.forEach(function (id) {
      window.clearTimeout(id);
    });
    state.timerPollTimers = [];
    Object.keys(state.runtime).forEach(function (id) {
      var rt = state.runtime[id];
      clearPendingForDevice(rt, errorMessage);
      if (rt.timerPendingTimer) {
        window.clearTimeout(rt.timerPendingTimer);
        rt.timerPendingTimer = null;
      }
      rt.timerPendingCount = 0;
      if (rt.wifiScan && rt.wifiScan.timer) {
        window.clearTimeout(rt.wifiScan.timer);
        rt.wifiScan.timer = null;
      }
      if (rt.wifiScan) {
        rt.wifiScan.scanning = false;
      }
    });
  }

  // ── Topic helpers (%prefix%/%topic%/) ───────────────────────────────────
  function cmndTopic(topic, cmd) {
    return 'cmnd/' + topic + '/' + cmd;
  }
  function cmndPowerTopic(topic, channel) {
    return 'cmnd/' + topic + '/' + normalizeChannel(channel);
  }
  function statPowerTopic(topic, channel) {
    return 'stat/' + topic + '/' + normalizeChannel(channel);
  }
  function statResultTopic(topic) {
    return 'stat/' + topic + '/RESULT';
  }
  function statStatus5Topic(topic) {
    return 'stat/' + topic + '/STATUS5';
  }
  function statStatus11Topic(topic) {
    return 'stat/' + topic + '/STATUS11';
  }
  function teleStateTopic(topic) {
    return 'tele/' + topic + '/STATE';
  }
  function teleLwtTopic(topic) {
    return 'tele/' + topic + '/LWT';
  }

  function validateTopicInput(raw, editingId) {
    var topic = String(raw || '').trim();
    if (!topic) {
      return { ok: false, errorKey: 'validationTopicRequired', topic: '' };
    }
    if (/[\/+#\s]/.test(topic)) {
      return { ok: false, errorKey: 'validationTopicChars', topic: topic };
    }
    var duplicate = state.devices.some(function (d) {
      return d.topic.toLowerCase() === topic.toLowerCase() && d.id !== editingId;
    });
    if (duplicate) {
      return { ok: false, errorKey: 'validationTopicDuplicate', topic: topic };
    }
    return { ok: true, errorKey: null, topic: topic };
  }

  function buildSetupCommand(rawTopic) {
    var cleaned = String(rawTopic || '').trim().replace(/[\/+#\s]+/g, '');
    var topicPart = cleaned || '<topic>';
    return (
      'Backlog MqttHost mqtt.flespi.io; MqttPort 1883; MqttUser YOUR_TOKEN; MqttPassword abc; Topic ' +
      topicPart +
      '; SetOption3 1'
    );
  }

  // ── Connection Lifecycle ────────────────────────────────────────────────
  function setConnectionStatus(status) {
    state.connectionStatus = status;
    renderHeaderStatus();
    renderUpdateBanner();
    renderHome();
    renderTimersScreen();
    renderWifiScreen();
    renderSettingsInfo();
  }

  function disconnectBroker(nextStatus) {
    clearAllPending(t('errConnLost'));
    if (state.mqttClient) {
      var old = state.mqttClient;
      state.mqttClient = null;
      state.subscribedTopics.clear();
      try {
        old.removeAllListeners();
        old.end(true);
      } catch (_) {
        // Ignore teardown error
      }
    }
    // Reset LWT to unknown when disconnected so UI never claims stale Online
    Object.keys(state.runtime).forEach(function (id) {
      state.runtime[id].lwt = 'unknown';
    });
    if (nextStatus) {
      setConnectionStatus(nextStatus);
    }
  }

  function connectBroker() {
    if (!state.token) {
      disconnectBroker('no_token');
      return;
    }

    if (!navigator.onLine) {
      disconnectBroker('no_internet');
      return;
    }

    if (typeof window.mqtt === 'undefined' || typeof window.mqtt.connect !== 'function') {
      setConnectionStatus('disconnected');
      return;
    }

    disconnectBroker('connecting');

    var authFailed = false;

    var client = window.mqtt.connect(BROKER_URL, {
      clientId: state.clientId,
      username: state.token,
      password: '',
      clean: true,
      protocolVersion: 4,
      queueQoSZero: false, // Critical: never queue commands while offline
      resubscribe: true,
      reconnectPeriod: 4000,
      connectTimeout: 10000,
      keepalive: 30,
    });

    state.mqttClient = client;

    client.on('connect', function () {
      if (state.mqttClient !== client) return;
      authFailed = false;
      state.subscribedTopics.clear();
      setConnectionStatus('connected');
      syncSubscriptions(true);
    });

    client.on('reconnect', function () {
      if (state.mqttClient !== client || authFailed) return;
      clearAllPending(t('errConnLost'));
      Object.keys(state.runtime).forEach(function (id) {
        state.runtime[id].lwt = 'unknown';
      });
      setConnectionStatus(navigator.onLine ? 'reconnecting' : 'no_internet');
    });

    client.on('offline', function () {
      if (state.mqttClient !== client) return;
      clearAllPending(t('errConnLost'));
      Object.keys(state.runtime).forEach(function (id) {
        state.runtime[id].lwt = 'unknown';
      });
      setConnectionStatus(navigator.onLine ? 'reconnecting' : 'no_internet');
    });

    client.on('close', function () {
      if (state.mqttClient !== client) return;
      clearAllPending(t('errConnLost'));
      if (authFailed) {
        setConnectionStatus('auth_error');
      } else if (!navigator.onLine) {
        setConnectionStatus('no_internet');
      } else if (!client.connected && !client.reconnecting) {
        setConnectionStatus('disconnected');
      }
    });

    client.on('error', function (err) {
      if (state.mqttClient !== client) return;
      clearAllPending(t('errConnLost'));
      var msg = (err && err.message ? String(err.message) : '').toLowerCase();
      var code = err && typeof err.code === 'number' ? err.code : null;
      // Ignore transient network/connack timeouts — NEVER report them as "Wrong token"!
      var isTimeoutOrNetwork =
        msg.indexOf('timeout') !== -1 ||
        msg.indexOf('keepalive') !== -1 ||
        msg.indexOf('websocket') !== -1 ||
        msg.indexOf('network') !== -1 ||
        msg.indexOf('econn') !== -1;
      // Strictly match real MQTT authentication rejection (return codes 4 & 5)
      var isRealAuthReject =
        !isTimeoutOrNetwork &&
        (msg.indexOf('not authorized') !== -1 ||
          msg.indexOf('bad username') !== -1 ||
          msg.indexOf('bad user name') !== -1 ||
          code === 4 ||
          code === 5);
      // Do NOT log err details containing credentials
      if (isRealAuthReject) {
        authFailed = true;
        // Stop endless reconnect loop only when broker explicitly rejected token
        try {
          client.end(true);
        } catch (_) {
          // Ignore
        }
        state.mqttClient = null;
        state.subscribedTopics.clear();
        setConnectionStatus('auth_error');
      } else if (!navigator.onLine) {
        setConnectionStatus('no_internet');
      } else {
        setConnectionStatus('reconnecting');
      }
    });

    client.on('message', function (topic, payloadBuf, packet) {
      if (state.mqttClient !== client) return;
      var text = payloadBuf ? payloadBuf.toString() : '';
      var isRetained = Boolean(packet && packet.retain);
      handleIncomingMessage(topic, text, isRetained);
    });
  }

  function syncSubscriptions(queryStateOnAll) {
    var client = state.mqttClient;
    if (!client || !client.connected) return;

    var desired = new Set();
    state.devices.forEach(function (dev) {
      desired.add(statPowerTopic(dev.topic, dev.channel));
      desired.add(statResultTopic(dev.topic));
      desired.add(statStatus5Topic(dev.topic));
      desired.add(statStatus11Topic(dev.topic));
      desired.add(teleStateTopic(dev.topic));
      desired.add(teleLwtTopic(dev.topic));
    });

    // Unsubscribe removed topics
    state.subscribedTopics.forEach(function (existing) {
      if (!desired.has(existing)) {
        client.unsubscribe(existing);
        state.subscribedTopics.delete(existing);
      }
    });

    // Subscribe first, THEN publish empty payload to cmnd/<topic>/<channel> once SUBACK completes
    state.devices.forEach(function (dev) {
      var deviceTopics = [
        statPowerTopic(dev.topic, dev.channel),
        statResultTopic(dev.topic),
        statStatus5Topic(dev.topic),
        statStatus11Topic(dev.topic),
        teleStateTopic(dev.topic),
        teleLwtTopic(dev.topic),
      ];
      var missing = deviceTopics.filter(function (tp) {
        return !state.subscribedTopics.has(tp);
      });

      if (missing.length > 0) {
        missing.forEach(function (tp) {
          state.subscribedTopics.add(tp);
        });
        client.subscribe(missing, { qos: 0 }, function (err) {
          if (state.mqttClient !== client || !client.connected) return;
          if (err) {
            missing.forEach(function (tp) {
              state.subscribedTopics.delete(tp);
            });
            return;
          }
          // Guaranteed order: subscribe acknowledged -> publish empty read query
          queryDeviceState(dev);
        });
      } else if (queryStateOnAll) {
        queryDeviceState(dev);
      }
    });
  }

  function queryDeviceState(device) {
    var client = state.mqttClient;
    if (!client || !client.connected || !navigator.onLine) return;
    try {
      client.publish(cmndPowerTopic(device.topic, device.channel), '', { qos: 0, retain: false });
    } catch (_) {
      // Ignore read query failure
    }
  }

  function extractPowerFromStateJson(json, channel) {
    var ch = normalizeChannel(channel);
    if (ch === 'POWER') {
      return json.POWER !== undefined ? json.POWER : json.POWER1;
    }
    if (ch === 'POWER1') {
      return json.POWER1 !== undefined ? json.POWER1 : json.POWER;
    }
    return json[ch];
  }

  function handleIncomingMessage(topic, rawText, isRetained) {
    var text = rawText.trim();
    var touchedHome = false;
    var touchedTimers = false;
    var touchedWifi = false;

    state.devices.forEach(function (dev) {
      var rt = ensureRuntime(dev);

      // Online / Offline LWT
      if (topic === teleLwtTopic(dev.topic)) {
        var lower = text.toLowerCase();
        if (lower === 'online') {
          rt.lwt = 'online';
          if (rt.error === t('disabledDeviceOffline')) rt.error = null;
          touchedHome = true;
          touchedTimers = true;
          touchedWifi = true;
        } else if (lower === 'offline') {
          rt.lwt = 'offline';
          clearPendingForDevice(rt, t('disabledDeviceOffline'));
          touchedHome = true;
          touchedTimers = true;
          touchedWifi = true;
        }
        return;
      }

      // Direct command confirmation: stat/<topic>/<channel>
      if (topic === statPowerTopic(dev.topic, dev.channel)) {
        var powerVal = parsePowerValue(text);
        if (powerVal) {
          applyConfirmedPower(rt, powerVal, isRetained);
          touchedHome = true;
        }
        return;
      }

      // Periodic state telemetry: tele/<topic>/STATE
      if (topic === teleStateTopic(dev.topic)) {
        try {
          var json = JSON.parse(text);
          var rawPower = extractPowerFromStateJson(json, dev.channel);
          var parsed = parsePowerValue(rawPower);
          if (parsed) {
            applyConfirmedPower(rt, parsed, isRetained);
            touchedHome = true;
          }
          if (json.Time) {
            rt.deviceTime = formatDeviceClock(json.Time);
            touchedTimers = true;
          }
          if (json.Wifi && typeof json.Wifi === 'object') {
            applyWifiObject(rt, json.Wifi);
            touchedWifi = true;
          }
        } catch (_) {
          // Ignore malformed telemetry payload
        }
        return;
      }

      // RESULT payloads (Timers, Timer1..16, Time, WiFiScan)
      if (topic === statResultTopic(dev.topic)) {
        try {
          var res = JSON.parse(text);
          if (!isRetained && rt.lwt !== 'online') {
            rt.lwt = 'online';
            touchedHome = true;
          }
          if (res.Timers !== undefined) {
            var tv = String(res.Timers).toUpperCase();
            rt.timersEnabled = tv === 'ON' || tv === '1';
            touchedTimers = true;
          }
          if (res.Time) {
            rt.deviceTime = formatDeviceClock(res.Time);
            touchedTimers = true;
          }
          // Parse Timer1..Timer16 responses
          for (var slot = 1; slot <= 16; slot++) {
            var key = 'Timer' + slot;
            if (res[key] && typeof res[key] === 'object') {
              rt.timers[slot] = res[key];
              if (rt.timerPendingCount > 0) {
                rt.timerPendingCount -= 1;
                if (rt.timerPendingCount === 0 && rt.timerPendingTimer) {
                  window.clearTimeout(rt.timerPendingTimer);
                  rt.timerPendingTimer = null;
                  rt.timerError = null;
                }
              }
              touchedTimers = true;
            }
          }
          // Parse WiFiScan results
          if (res.WiFiScan !== undefined) {
            if (typeof res.WiFiScan === 'string') {
              var ws = res.WiFiScan.toLowerCase();
              if (ws.indexOf('scanning') !== -1) {
                rt.wifiScan.scanning = true;
                rt.wifiScan.error = null;
              } else {
                stopWifiScanTimer(rt);
                rt.wifiScan.scanning = false;
                rt.wifiScan.results = [];
                rt.wifiScan.error = res.WiFiScan;
              }
            } else if (res.WiFiScan && typeof res.WiFiScan === 'object') {
              stopWifiScanTimer(rt);
              rt.wifiScan.scanning = false;
              rt.wifiScan.error = null;
              var list = [];
              Object.keys(res.WiFiScan).forEach(function (netKey) {
                var n = res.WiFiScan[netKey];
                if (n && n.SSId) {
                  list.push({
                    ssid: String(n.SSId),
                    rssi: parseInt(n.RSSI, 10) || 0,
                    signal: n.Signal !== undefined ? String(n.Signal) : '',
                    channel: n.Channel !== undefined ? String(n.Channel) : '',
                    encryption: n.Encryption ? String(n.Encryption) : '',
                  });
                }
              });
              list.sort(function (a, b) {
                return b.rssi - a.rssi;
              });
              rt.wifiScan.results = list;
            }
            touchedWifi = true;
          }
        } catch (_) {
          // Ignore malformed RESULT payload
        }
        return;
      }

      // Status 5 (IP address & network info)
      if (topic === statStatus5Topic(dev.topic)) {
        try {
          var s5 = JSON.parse(text);
          if (s5.StatusNET && s5.StatusNET.IPAddress) {
            rt.wifi.ip = String(s5.StatusNET.IPAddress);
            touchedWifi = true;
          }
        } catch (_) {
          // Ignore
        }
        return;
      }

      // Status 11 (Live Wi-Fi SSID, signal, channel, device time)
      if (topic === statStatus11Topic(dev.topic)) {
        try {
          var s11 = JSON.parse(text);
          if (s11.StatusSTS) {
            if (s11.StatusSTS.Wifi) {
              applyWifiObject(rt, s11.StatusSTS.Wifi);
              touchedWifi = true;
            }
            if (s11.StatusSTS.Time) {
              rt.deviceTime = formatDeviceClock(s11.StatusSTS.Time);
              touchedTimers = true;
            }
          }
        } catch (_) {
          // Ignore
        }
      }
    });

    if (touchedHome) {
      renderHome();
    }
    if (touchedTimers) {
      renderTimersScreen();
    }
    if (touchedWifi) {
      renderWifiScreen();
    }
  }

  function applyWifiObject(rt, wifiObj) {
    if (wifiObj.SSId !== undefined) rt.wifi.ssid = String(wifiObj.SSId);
    if (wifiObj.RSSI !== undefined) rt.wifi.rssi = parseInt(wifiObj.RSSI, 10);
    if (wifiObj.Signal !== undefined) rt.wifi.signal = parseInt(wifiObj.Signal, 10);
    if (wifiObj.Channel !== undefined) rt.wifi.channel = String(wifiObj.Channel);
  }

  function formatDeviceClock(isoLike) {
    var s = String(isoLike || '');
    var tIdx = s.indexOf('T');
    return tIdx !== -1 ? s.slice(tIdx + 1, tIdx + 9) : s;
  }

  function stopWifiScanTimer(rt) {
    if (rt.wifiScan && rt.wifiScan.timer) {
      window.clearTimeout(rt.wifiScan.timer);
      rt.wifiScan.timer = null;
    }
  }

  function parsePowerValue(value) {
    if (value === undefined || value === null) return null;
    var up = String(value).trim().toUpperCase();
    if (up === 'ON' || up === '1' || up === 'TRUE') return 'ON';
    if (up === 'OFF' || up === '0' || up === 'FALSE') return 'OFF';
    return null;
  }

  function applyConfirmedPower(rt, nextPower, isRetained) {
    var hadPending = rt.loading;
    rt.power = nextPower;
    rt.lastUpdated = Date.now();

    // Any live (non-retained) state reply proves the device is online
    if (!isRetained) {
      rt.lwt = 'online';
      if (rt.error === t('disabledDeviceOffline')) rt.error = null;
    }

    if (hadPending) {
      clearPendingForDevice(rt, null);
      rt.error = null;
      rt.justConfirmed = true;
      window.setTimeout(function () {
        rt.justConfirmed = false;
        renderHome();
      }, 600);
    } else if (rt.error === t('errTimeout5s')) {
      rt.error = null;
    }
  }

  // ── Command Sending (Never retained, never queued, 5s timeout) ──────────
  function isDeviceControllable(rt) {
    if (!state.token) return { ok: false, reason: t('disabledNoToken') };
    if (!navigator.onLine) return { ok: false, reason: t('disabledNoInternet') };
    if (state.connectionStatus !== 'connected' || !state.mqttClient || !state.mqttClient.connected) {
      return { ok: false, reason: t('disabledBrokerOffline') };
    }
    if (rt.lwt === 'offline') return { ok: false, reason: t('disabledDeviceOffline') };
    if (rt.lwt !== 'online') return { ok: false, reason: t('disabledChecking') };
    return { ok: true, reason: '' };
  }

  function requestToggle(deviceId) {
    var dev = state.devices.find(function (d) {
      return d.id === deviceId;
    });
    if (!dev) return;
    var rt = ensureRuntime(dev);
    if (rt.loading) return;

    var check = isDeviceControllable(rt);
    if (!check.ok) {
      rt.error = check.reason;
      renderHome();
      return;
    }

    var target = rt.power === 'ON' ? 'OFF' : 'ON';

    if (dev.confirmBeforeSwitch) {
      openConfirmModal({
        title: t(target === 'ON' ? 'confirmSwitchOnTitle' : 'confirmSwitchOffTitle', {
          name: dev.name,
        }),
        desc: t('confirmSwitchDesc'),
        okLabel: t(target === 'ON' ? 'btnConfirmOn' : 'btnConfirmOff'),
        danger: false,
        onConfirm: function () {
          sendSwitchCommand(dev, target);
        },
      });
      return;
    }

    sendSwitchCommand(dev, target);
  }

  function sendSwitchCommand(dev, target) {
    var rt = ensureRuntime(dev);
    var client = state.mqttClient;

    // Strict pre-flight guard: never queue if connection dropped right before tap
    if (!client || !client.connected || !navigator.onLine || rt.lwt !== 'online') {
      rt.error = t('disabledBrokerOffline');
      renderHome();
      return;
    }

    clearPendingForDevice(rt, null);
    rt.loading = true;
    rt.pendingTarget = target;
    rt.error = null;

    // Strict 5-second timeout waiting for device confirmation
    rt.pendingTimer = window.setTimeout(function () {
      rt.pendingTimer = null;
      if (rt.loading) {
        rt.loading = false;
        rt.pendingTarget = null;
        rt.error = t('errTimeout5s');
        renderHome();
      }
    }, COMMAND_TIMEOUT_MS);

    renderHome();

    try {
      client.publish(cmndPowerTopic(dev.topic, dev.channel), target, { qos: 0, retain: false }, function (err) {
        if (err) {
          clearPendingForDevice(rt, t('errPublishFailed'));
          renderHome();
        }
      });
    } catch (_) {
      clearPendingForDevice(rt, t('errPublishFailed'));
      renderHome();
    }
  }

  // ── UI Rendering ────────────────────────────────────────────────────────
  function applyTheme(theme) {
    state.theme = theme === 'dark' ? 'dark' : 'light';
    document.documentElement.setAttribute('data-theme', state.theme);
    var metaTheme = document.querySelector('meta[name="theme-color"]');
    if (metaTheme) {
      metaTheme.setAttribute('content', state.theme === 'dark' ? '#071611' : '#0d2b22');
    }
    writeStorage(STORAGE_KEYS.theme, state.theme);
    updateSegmentButtons();
  }

  function applyLanguage(lang) {
    state.lang = lang === 'hi' ? 'hi' : 'en';
    document.documentElement.setAttribute('lang', state.lang);
    writeStorage(STORAGE_KEYS.lang, state.lang);

    document.querySelectorAll('[data-i18n]').forEach(function (el) {
      el.textContent = t(el.getAttribute('data-i18n'));
    });

    document.querySelectorAll('[data-i18n-placeholder]').forEach(function (el) {
      el.setAttribute('placeholder', t(el.getAttribute('data-i18n-placeholder')));
    });

    var langBtn = document.getElementById('langToggleBtn');
    if (langBtn) {
      langBtn.textContent = state.lang === 'en' ? 'हिं' : 'EN';
    }

    var tokenInput = document.getElementById('flespiTokenInput');
    var visBtn = document.getElementById('toggleTokenVisBtn');
    if (tokenInput && visBtn) {
      visBtn.textContent = tokenInput.type === 'password' ? t('btnShow') : t('btnHide');
    }

    updateSegmentButtons();
    renderHeaderStatus();
    renderUpdateBanner();
    renderHome();
    renderDeviceSelectors();
    renderTimerDayButtons();
    renderTimersScreen();
    renderWifiScreen();
    renderSavedDevices();
    renderSettingsInfo();
    syncDeviceFormLabels();
  }

  function updateSegmentButtons() {
    document.getElementById('themeLightBtn').classList.toggle('is-active', state.theme === 'light');
    document.getElementById('themeDarkBtn').classList.toggle('is-active', state.theme === 'dark');
    document.getElementById('langEnBtn').classList.toggle('is-active', state.lang === 'en');
    document.getElementById('langHiBtn').classList.toggle('is-active', state.lang === 'hi');
  }

  function connLabelFor(status) {
    switch (status) {
      case 'no_token':
        return t('connNoToken');
      case 'no_internet':
        return t('connOfflineNet');
      case 'connecting':
        return t('connConnecting');
      case 'connected':
        return t('connConnected');
      case 'reconnecting':
        return t('connReconnecting');
      case 'auth_error':
        return t('connAuthError');
      default:
        return t('connDisconnected');
    }
  }

  function renderHeaderStatus() {
    var pill = document.getElementById('headerConnPill');
    var label = document.getElementById('headerConnLabel');
    if (!pill || !label) return;
    pill.setAttribute('data-status', state.connectionStatus);
    label.textContent = connLabelFor(state.connectionStatus);
  }

  function formatUpdatedTime(ts) {
    if (!ts) return t('neverUpdated');
    var diffSec = Math.max(0, Math.floor((Date.now() - ts) / 1000));
    var timeStr = new Date(ts).toLocaleTimeString(state.lang === 'hi' ? 'hi-IN' : 'en-IN', {
      hour: '2-digit',
      minute: '2-digit',
      second: '2-digit',
    });
    if (diffSec < 5) return t('lastUpdated') + ': ' + t('justNow');
    return t('lastUpdated') + ': ' + timeStr;
  }

  function renderBanner() {
    var mount = document.getElementById('homeBannerMount');
    if (!mount) return;

    var cfg = null;
    if (!state.token) {
      cfg = {
        tone: 'gold',
        title: t('bannerNoTokenTitle'),
        desc: t('bannerNoTokenDesc'),
        btn: t('bannerNoTokenBtn'),
        action: function () {
          switchScreen('settings');
        },
      };
    } else if (!navigator.onLine || state.connectionStatus === 'no_internet') {
      cfg = {
        tone: 'error',
        title: t('bannerNoNetTitle'),
        desc: t('bannerNoNetDesc'),
        btn: null,
        action: null,
      };
    } else if (state.connectionStatus === 'auth_error') {
      cfg = {
        tone: 'error',
        title: t('bannerAuthTitle'),
        desc: t('bannerAuthDesc'),
        btn: t('bannerNoTokenBtn'),
        action: function () {
          switchScreen('settings');
        },
      };
    } else if (state.connectionStatus === 'disconnected') {
      cfg = {
        tone: 'warn',
        title: t('bannerDisconnectedTitle'),
        desc: t('bannerDisconnectedDesc'),
        btn: t('bannerReconnectBtn'),
        action: connectBroker,
      };
    }

    mount.innerHTML = '';
    if (!cfg) return;

    var banner = document.createElement('div');
    banner.className = 'alert-banner';
    banner.setAttribute('data-tone', cfg.tone);

    var body = document.createElement('div');
    body.className = 'alert-banner-body';
    body.innerHTML =
      '<svg class="alert-icon" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
      '<circle cx="12" cy="12" r="10"/><line x1="12" y1="8" x2="12" y2="12"/><line x1="12" y1="16" x2="12.01" y2="16"/>' +
      '</svg>';

    var textWrap = document.createElement('div');
    var titleEl = document.createElement('p');
    titleEl.className = 'alert-title';
    titleEl.textContent = cfg.title;
    var descEl = document.createElement('p');
    descEl.className = 'alert-desc';
    descEl.textContent = cfg.desc;
    textWrap.appendChild(titleEl);
    textWrap.appendChild(descEl);
    body.appendChild(textWrap);
    banner.appendChild(body);

    if (cfg.btn && cfg.action) {
      var btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'alert-action';
      btn.textContent = cfg.btn;
      btn.addEventListener('click', cfg.action);
      banner.appendChild(btn);
    }

    mount.appendChild(banner);
  }

  function renderHome() {
    renderBanner();

    var grid = document.getElementById('deviceGrid');
    if (!grid) return;
    grid.innerHTML = '';
    grid.classList.toggle('has-multiple', state.devices.length > 1);

    if (state.devices.length === 0) {
      var empty = document.createElement('div');
      empty.className = 'empty-state';
      empty.innerHTML =
        '<h3>' + escapeHtml(t('emptyTitle')) + '</h3>' +
        '<p>' + escapeHtml(t('emptyDesc')) + '</p>' +
        '<div class="btn-row" style="justify-content:center">' +
        '<button type="button" class="btn btn-primary" id="emptyAddBtn">' + escapeHtml(t('emptyAddBtn')) + '</button>' +
        '<button type="button" class="btn btn-secondary" id="emptyRestoreBtn">' + escapeHtml(t('emptyRestoreDefault')) + '</button>' +
        '</div>';
      grid.appendChild(empty);

      empty.querySelector('#emptyAddBtn').addEventListener('click', function () {
        switchScreen('devices');
      });
      empty.querySelector('#emptyRestoreBtn').addEventListener('click', function () {
        state.devices = [Object.assign({}, DEFAULT_DEVICE)];
        saveDevices();
        ensureRuntime(DEFAULT_DEVICE);
        syncSubscriptions(true);
        renderHome();
        renderSavedDevices();
      });
      return;
    }

    state.devices.forEach(function (dev) {
      var rt = ensureRuntime(dev);
      var check = isDeviceControllable(rt);
      var card = document.createElement('article');
      card.className = 'device-card';
      card.setAttribute('data-power', rt.power || 'UNKNOWN');
      card.setAttribute('data-loading', rt.loading ? 'true' : 'false');

      // Header row
      var header = document.createElement('div');
      header.className = 'device-card-header';

      var titleWrap = document.createElement('div');
      titleWrap.className = 'device-title-wrap';

      var nameRow = document.createElement('div');
      nameRow.className = 'device-name-row';

      var nameEl = document.createElement('h3');
      nameEl.className = 'device-name';
      nameEl.textContent = dev.name;
      nameRow.appendChild(nameEl);

      if (dev.confirmBeforeSwitch) {
        var lockBadge = document.createElement('span');
        lockBadge.className = 'protected-badge';
        lockBadge.innerHTML =
          '<svg width="11" height="11" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.2" stroke-linecap="round" stroke-linejoin="round">' +
          '<rect x="4" y="11" width="16" height="10" rx="2"/><path d="M8 11V7a4 4 0 0 1 8 0v4"/></svg>' +
          '<span>' + escapeHtml(t('confirmRequiredTag')) + '</span>';
        nameRow.appendChild(lockBadge);
      }

      var topicEl = document.createElement('p');
      topicEl.className = 'device-topic';
      topicEl.textContent = dev.topic + ' · ' + normalizeChannel(dev.channel);

      titleWrap.appendChild(nameRow);
      titleWrap.appendChild(topicEl);

      // Online / Offline / Checking badge
      var lwtBadge = document.createElement('span');
      lwtBadge.className = 'lwt-badge';
      var lwtDisplayState =
        state.connectionStatus !== 'connected'
          ? 'offline'
          : rt.lwt;
      lwtBadge.setAttribute('data-lwt', lwtDisplayState);
      var lwtText =
        state.connectionStatus !== 'connected'
          ? t('offline')
          : rt.lwt === 'online'
            ? t('online')
            : rt.lwt === 'offline'
              ? t('offline')
              : t('checking');
      lwtBadge.innerHTML = '<span class="lwt-dot"></span><span>' + escapeHtml(lwtText) + '</span>';

      header.appendChild(titleWrap);
      header.appendChild(lwtBadge);
      card.appendChild(header);

      // Center giant power button
      var stage = document.createElement('div');
      stage.className = 'power-stage';

      var ringWrap = document.createElement('div');
      ringWrap.className = 'power-ring-wrap';

      var orbit = document.createElement('div');
      orbit.className = 'power-orbit';
      ringWrap.appendChild(orbit);

      var powerBtn = document.createElement('button');
      powerBtn.type = 'button';
      powerBtn.className = 'power-btn' + (rt.justConfirmed ? ' is-confirmed' : '');
      powerBtn.setAttribute('data-state', rt.power || 'UNKNOWN');
      powerBtn.disabled = !check.ok || rt.loading;
      powerBtn.setAttribute(
        'aria-label',
        dev.name + ' ' + (rt.power === 'ON' ? t('stateOn') : rt.power === 'OFF' ? t('stateOff') : t('stateUnknown'))
      );

      if (rt.loading) {
        powerBtn.innerHTML =
          '<span class="power-btn-spinner" aria-hidden="true"></span>' +
          '<span class="power-btn-state">' + escapeHtml(t('stateWaiting')) + '</span>';
      } else {
        var btnStateText =
          rt.power === 'ON' ? t('stateOn') : rt.power === 'OFF' ? t('stateOff') : '—';
        powerBtn.innerHTML =
          '<svg class="power-svg" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-linecap="round">' +
          '<path d="M18.36 6.64a9 9 0 1 1-12.73 0"/><line x1="12" y1="2" x2="12" y2="12"/>' +
          '</svg>' +
          '<span class="power-btn-state">' + escapeHtml(btnStateText) + '</span>';
      }

      powerBtn.addEventListener('click', function () {
        requestToggle(dev.id);
      });

      ringWrap.appendChild(powerBtn);
      stage.appendChild(ringWrap);

      var readout = document.createElement('div');
      readout.className = 'power-readout';

      var statusText = document.createElement('p');
      statusText.className = 'power-status-text';
      statusText.setAttribute('data-state', rt.power || 'UNKNOWN');
      statusText.textContent = rt.loading
        ? t('stateWaiting')
        : rt.power === 'ON'
          ? t('stateOn')
          : rt.power === 'OFF'
            ? t('stateOff')
            : t('stateUnknown');

      var hint = document.createElement('p');
      hint.className = 'power-hint';
      if (rt.loading) {
        hint.textContent =
          (rt.pendingTarget === 'ON' ? t('stateOn') : t('stateOff')) + ' · ' + t('stateWaiting');
      } else if (!check.ok) {
        hint.textContent = check.reason;
      } else if (rt.power === 'ON') {
        hint.textContent = t('tapToTurnOff');
      } else {
        hint.textContent = t('tapToTurnOn');
      }

      readout.appendChild(statusText);
      readout.appendChild(hint);
      stage.appendChild(readout);
      card.appendChild(stage);

      // Error box (5s timeout, connection lost, etc.)
      if (rt.error) {
        var errBox = document.createElement('div');
        errBox.className = 'card-error';
        errBox.innerHTML =
          '<svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" stroke-linecap="round" stroke-linejoin="round">' +
          '<path d="M10.29 3.86 1.82 18a2 2 0 0 0 1.71 3h16.94a2 2 0 0 0 1.71-3L13.71 3.86a2 2 0 0 0-3.42 0z"/>' +
          '<line x1="12" y1="9" x2="12" y2="13"/><line x1="12" y1="17" x2="12.01" y2="17"/></svg>';
        var errSpan = document.createElement('span');
        errSpan.textContent = rt.error;
        errBox.appendChild(errSpan);
        card.appendChild(errBox);
      }

      // Footer
      var footer = document.createElement('div');
      footer.className = 'device-card-footer';

      var updatedEl = document.createElement('span');
      updatedEl.className = 'updated-text';
      updatedEl.setAttribute('data-device-id', dev.id);
      updatedEl.textContent = formatUpdatedTime(rt.lastUpdated);

      var refreshBtn = document.createElement('button');
      refreshBtn.type = 'button';
      refreshBtn.className = 'icon-btn';
      refreshBtn.disabled = state.connectionStatus !== 'connected' || !navigator.onLine;
      refreshBtn.setAttribute('aria-label', t('refreshState'));
      refreshBtn.innerHTML =
        '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.1" stroke-linecap="round" stroke-linejoin="round">' +
        '<path d="M21 12a9 9 0 1 1-2.64-6.36L21 8"/><polyline points="21 3 21 8 16 8"/></svg>' +
        '<span>' + escapeHtml(t('refreshState')) + '</span>';
      refreshBtn.addEventListener('click', function () {
        queryDeviceState(dev);
      });

      footer.appendChild(updatedEl);
      footer.appendChild(refreshBtn);
      card.appendChild(footer);

      grid.appendChild(card);
    });
  }

  function renderSavedDevices() {
    var list = document.getElementById('savedDevicesList');
    var badge = document.getElementById('deviceCountBadge');
    if (!list || !badge) return;

    badge.textContent = String(state.devices.length);
    list.innerHTML = '';

    if (state.devices.length === 0) {
      var p = document.createElement('p');
      p.className = 'field-help';
      p.textContent = t('emptyTitle');
      list.appendChild(p);
      return;
    }

    state.devices.forEach(function (dev) {
      var item = document.createElement('div');
      item.className = 'saved-item';

      var info = document.createElement('div');
      info.className = 'saved-item-info';

      var nameEl = document.createElement('p');
      nameEl.className = 'saved-item-name';
      nameEl.textContent = dev.name;

      var chBadge = document.createElement('span');
      chBadge.className = 'channel-pill';
      chBadge.textContent = normalizeChannel(dev.channel);
      nameEl.appendChild(chBadge);

      if (dev.confirmBeforeSwitch) {
        var tag = document.createElement('span');
        tag.className = 'protected-badge';
        tag.textContent = t('confirmRequiredTag');
        nameEl.appendChild(tag);
      }

      var topicEl = document.createElement('p');
      topicEl.className = 'saved-item-topic';
      topicEl.textContent = dev.topic;

      info.appendChild(nameEl);
      info.appendChild(topicEl);

      var actions = document.createElement('div');
      actions.className = 'saved-item-actions';

      var editBtn = document.createElement('button');
      editBtn.type = 'button';
      editBtn.className = 'chip-btn';
      editBtn.textContent = t('btnRename');
      editBtn.addEventListener('click', function () {
        startEditingDevice(dev);
      });

      // Delete option is intentionally hidden inside Edit -> Advanced / Danger Zone
      actions.appendChild(editBtn);

      item.appendChild(info);
      item.appendChild(actions);
      list.appendChild(item);
    });
  }

  function renderSettingsInfo() {
    var tokenBadge = document.getElementById('tokenStatusBadge');
    var tokenDanger = document.getElementById('tokenDangerDetails');
    var connVal = document.getElementById('settingsConnVal');
    var clientIdVal = document.getElementById('settingsClientIdVal');

    if (tokenBadge) {
      var hasTok = Boolean(state.token);
      tokenBadge.textContent = hasTok ? t('tokenStoredBadge') : t('tokenNotSetBadge');
      tokenBadge.setAttribute('data-tone', hasTok ? 'ok' : '');
    }
    if (tokenDanger) {
      tokenDanger.hidden = !state.token;
      if (!state.token) tokenDanger.open = false;
    }
    if (connVal) {
      connVal.textContent = connLabelFor(state.connectionStatus);
    }
    if (clientIdVal) {
      clientIdVal.textContent = state.clientId;
    }
    var verVal = document.getElementById('settingsVersionVal');
    if (verVal) {
      verVal.textContent = 'v' + APP_VERSION;
    }
    renderDiagnosticsList();
  }

  function renderDiagnosticsList() {
    var el = document.getElementById('diagList');
    if (!el) return;
    el.innerHTML = '';
    state.lastDiagResults.forEach(function (item) {
      var row = document.createElement('div');
      row.className = 'diag-row';
      var lbl = document.createElement('span');
      lbl.className = 'diag-label';
      lbl.textContent = t(item.labelKey);
      var pill = document.createElement('span');
      pill.className = 'diag-pill';
      pill.setAttribute('data-state', item.state);
      pill.textContent =
        item.state === 'fixed'
          ? t('diagFixed')
          : item.state === 'warn'
            ? t('diagNeedsAction')
            : t('diagOk');
      row.appendChild(lbl);
      row.appendChild(pill);
      el.appendChild(row);
    });
  }

  function runAutoDiagnostics(showFeedback) {
    var results = [];
    var fixedCount = 0;

    // 1. Storage & device list integrity (never touches token)
    var seen = new Set();
    var cleaned = [];
    var storageFixed = false;
    state.devices.forEach(function (d) {
      if (!d || !d.name || !d.topic) {
        storageFixed = true;
        return;
      }
      var cleanTopic = String(d.topic).trim();
      var cleanName = String(d.name).trim();
      var cleanCh = normalizeChannel(d.channel);
      if (
        !cleanName ||
        !cleanTopic ||
        /[\/+#\s]/.test(cleanTopic) ||
        seen.has(cleanTopic.toLowerCase())
      ) {
        storageFixed = true;
        return;
      }
      if (cleanCh !== d.channel || cleanTopic !== d.topic || cleanName !== d.name) {
        storageFixed = true;
      }
      seen.add(cleanTopic.toLowerCase());
      cleaned.push({
        id: d.id || 'dev-' + Date.now() + '-' + cleaned.length,
        name: cleanName,
        topic: cleanTopic,
        channel: cleanCh,
        confirmBeforeSwitch: Boolean(d.confirmBeforeSwitch),
      });
    });
    if (storageFixed) {
      state.devices = cleaned;
      saveDevices();
      fixedCount += 1;
    }
    results.push({ labelKey: 'diagCheckStorage', state: storageFixed ? 'fixed' : 'ok' });

    // 2. Clear stuck loading / pending / scan timers
    var stuckFixed = false;
    Object.keys(state.runtime).forEach(function (id) {
      var rt = state.runtime[id];
      if (rt.loading && !rt.pendingTimer) {
        rt.loading = false;
        rt.pendingTarget = null;
        stuckFixed = true;
      }
      if (rt.timerPendingCount > 0 && !rt.timerPendingTimer) {
        rt.timerPendingCount = 0;
        stuckFixed = true;
      }
      if (rt.wifiScan && rt.wifiScan.scanning && !rt.wifiScan.timer) {
        rt.wifiScan.scanning = false;
        stuckFixed = true;
      }
    });
    if (showFeedback && state.connectionStatus !== 'connected') {
      // On manual Auto-Fix when offline, guarantee zero leftover spinners
      Object.keys(state.runtime).forEach(function (id) {
        var rt = state.runtime[id];
        if (rt.loading || rt.timerPendingCount > 0 || (rt.wifiScan && rt.wifiScan.scanning)) {
          stuckFixed = true;
        }
      });
      clearAllPending(null);
    }
    if (stuckFixed) fixedCount += 1;
    results.push({ labelKey: 'diagCheckStuck', state: stuckFixed ? 'fixed' : 'ok' });

    // 3. MQTT broker connection health
    if (!state.token) {
      results.push({ labelKey: 'diagCheckMqtt', state: 'warn' });
    } else if (!navigator.onLine) {
      results.push({ labelKey: 'diagCheckMqtt', state: 'warn' });
    } else if (state.connectionStatus !== 'connected') {
      connectBroker();
      fixedCount += 1;
      results.push({ labelKey: 'diagCheckMqtt', state: 'fixed' });
    } else {
      results.push({ labelKey: 'diagCheckMqtt', state: 'ok' });
    }

    // 4. Topic subscriptions sync & live query
    if (state.connectionStatus === 'connected' && state.mqttClient && state.mqttClient.connected) {
      var expectedCount = state.devices.length * 6;
      var subsMissing = state.subscribedTopics.size < expectedCount;
      syncSubscriptions(showFeedback);
      if (subsMissing) fixedCount += 1;
      results.push({ labelKey: 'diagCheckSubs', state: subsMissing ? 'fixed' : 'ok' });
    } else {
      results.push({ labelKey: 'diagCheckSubs', state: state.token ? 'warn' : 'ok' });
    }

    // 5. Cache version cleanup (removes stale old SW caches)
    results.push({ labelKey: 'diagCheckCache', state: 'ok' });
    if (typeof window.caches !== 'undefined' && typeof window.caches.keys === 'function') {
      window.caches.keys().then(function (keys) {
        var current = 'kamdhenu-v' + APP_VERSION;
        var stale = keys.filter(function (k) {
          return k.indexOf('kamdhenu-') === 0 && k !== current;
        });
        if (stale.length > 0) {
          stale.forEach(function (k) {
            window.caches.delete(k);
          });
          var idx = state.lastDiagResults.findIndex(function (r) {
            return r.labelKey === 'diagCheckCache';
          });
          if (idx !== -1) state.lastDiagResults[idx].state = 'fixed';
          renderDiagnosticsList();
        }
      }).catch(function () {});
    }

    // 6. Runtime stability counter
    results.push({
      labelKey: 'diagCheckErrors',
      state: state.runtimeErrorCount === 0 ? 'ok' : 'warn',
    });

    state.lastDiagResults = results;
    renderDiagnosticsList();
    renderHome();
    renderDeviceSelectors();
    renderSavedDevices();
    if (showFeedback) {
      showToast(t('toastAutoFixDone', { fixed: fixedCount }));
    }
  }

  function renderUpdateBanner() {
    var mount = document.getElementById('updateBannerMount');
    if (!mount) return;
    mount.innerHTML = '';
    if (!state.waitingWorker) return;

    var bar = document.createElement('div');
    bar.className = 'update-banner';
    var span = document.createElement('span');
    span.textContent = t('updateAvailableText');
    var btn = document.createElement('button');
    btn.type = 'button';
    btn.textContent = t('btnReloadUpdate');
    btn.addEventListener('click', function () {
      if (state.waitingWorker) {
        state.waitingWorker.postMessage({ type: 'SKIP_WAITING' });
      } else {
        window.location.reload();
      }
    });
    bar.appendChild(span);
    bar.appendChild(btn);
    mount.appendChild(bar);
  }

  // ── Device CRUD ─────────────────────────────────────────────────────────
  function startEditingDevice(dev) {
    document.getElementById('editingDeviceId').value = dev.id;
    document.getElementById('deviceNameInput').value = dev.name;
    document.getElementById('deviceTopicInput').value = dev.topic;
    document.getElementById('deviceChannelInput').value = normalizeChannel(dev.channel);
    document.getElementById('deviceConfirmInput').checked = Boolean(dev.confirmBeforeSwitch);
    document.getElementById('deviceFormError').hidden = true;
    document.getElementById('deviceFormCancel').hidden = false;
    var danger = document.getElementById('editDangerDetails');
    if (danger) {
      danger.hidden = false;
      danger.open = false;
    }
    syncDeviceFormLabels();
    document.getElementById('deviceNameInput').focus();
  }

  function resetDeviceForm() {
    document.getElementById('editingDeviceId').value = '';
    document.getElementById('deviceNameInput').value = '';
    document.getElementById('deviceTopicInput').value = '';
    document.getElementById('deviceChannelInput').value = 'POWER';
    document.getElementById('deviceConfirmInput').checked = false;
    document.getElementById('deviceFormError').hidden = true;
    document.getElementById('deviceFormCancel').hidden = true;
    var danger = document.getElementById('editDangerDetails');
    if (danger) {
      danger.open = false;
      danger.hidden = true;
    }
    syncDeviceFormLabels();
  }

  function syncDeviceFormLabels() {
    var isEditing = Boolean(document.getElementById('editingDeviceId').value);
    document.getElementById('deviceFormTitle').textContent = isEditing
      ? t('editDeviceHeading')
      : t('addDeviceHeading');
    document.getElementById('deviceFormSubmit').textContent = isEditing
      ? t('btnSaveChanges')
      : t('btnAddDevice');
  }

  function handleDeviceFormSubmit(e) {
    e.preventDefault();
    var editingId = document.getElementById('editingDeviceId').value.trim();
    var name = document.getElementById('deviceNameInput').value.trim();
    var rawTopic = document.getElementById('deviceTopicInput').value;
    var channel = normalizeChannel(document.getElementById('deviceChannelInput').value);
    var confirmBeforeSwitch = document.getElementById('deviceConfirmInput').checked;
    var errEl = document.getElementById('deviceFormError');

    if (!name) {
      errEl.textContent = t('validationNameRequired');
      errEl.hidden = false;
      return;
    }
    var check = validateTopicInput(rawTopic, editingId);
    if (!check.ok) {
      errEl.textContent = t(check.errorKey);
      errEl.hidden = false;
      return;
    }
    var topic = check.topic;

    errEl.hidden = true;

    if (editingId) {
      var target = state.devices.find(function (d) {
        return d.id === editingId;
      });
      if (target) {
        var subChanged = target.topic !== topic || normalizeChannel(target.channel) !== channel;
        target.name = name;
        target.topic = topic;
        target.channel = channel;
        target.confirmBeforeSwitch = confirmBeforeSwitch;
        if (subChanged) {
          var rt = ensureRuntime(target);
          clearPendingForDevice(rt, null);
          rt.lwt = 'unknown';
          rt.power = null;
          rt.lastUpdated = null;
          rt.error = null;
        }
        saveDevices();
        syncSubscriptions(subChanged);
        showToast(t('toastDeviceUpdated'));
      }
    } else {
      var newDev = {
        id: 'dev-' + Date.now() + '-' + Math.random().toString(16).slice(2, 6),
        name: name,
        topic: topic,
        channel: channel,
        confirmBeforeSwitch: confirmBeforeSwitch,
      };
      state.devices.push(newDev);
      ensureRuntime(newDev);
      saveDevices();
      syncSubscriptions(false);
      showToast(t('toastDeviceAdded'));
    }

    resetDeviceForm();
    renderDeviceSelectors();
    renderSavedDevices();
    renderHome();
    renderTimersScreen();
    renderWifiScreen();
  }

  // ── Export / Import Device List (STRICTLY WITHOUT TOKEN) ────────────────
  function exportDevices() {
    var payload = {
      app: 'shree-kamdhenu-smart-control',
      version: 1,
      exportedAt: new Date().toISOString(),
      devices: state.devices.map(function (d) {
        return {
          id: d.id,
          name: d.name,
          topic: d.topic,
          channel: normalizeChannel(d.channel),
          confirmBeforeSwitch: Boolean(d.confirmBeforeSwitch),
        };
      }),
    };
    var blob = new Blob([JSON.stringify(payload, null, 2)], { type: 'application/json' });
    var url = URL.createObjectURL(blob);
    var a = document.createElement('a');
    var dateStamp = new Date().toISOString().slice(0, 10);
    a.href = url;
    a.download = 'kamdhenu-devices-' + dateStamp + '.json';
    document.body.appendChild(a);
    a.click();
    document.body.removeChild(a);
    URL.revokeObjectURL(url);
    showToast(t('toastExported'));
  }

  function handleImportFile(file) {
    if (!file) return;
    var reader = new FileReader();
    reader.onload = function () {
      var parsed;
      try {
        parsed = JSON.parse(String(reader.result || ''));
      } catch (_) {
        showToast(t('toastImportInvalid'));
        return;
      }

      var list = Array.isArray(parsed) ? parsed : parsed && Array.isArray(parsed.devices) ? parsed.devices : null;
      if (!list) {
        showToast(t('toastImportInvalid'));
        return;
      }

      var seenTopics = new Set(
        state.devices.map(function (d) {
          return d.topic.toLowerCase();
        })
      );
      var toAdd = [];
      var skipped = 0;

      list.forEach(function (item) {
        if (!item || typeof item !== 'object') {
          skipped += 1;
          return;
        }
        var name = String(item.name || '').trim().slice(0, 40);
        var topic = String(item.topic || '').trim().slice(0, 64);
        if (!name || !topic || /[\/+#\s]/.test(topic) || seenTopics.has(topic.toLowerCase())) {
          skipped += 1;
          return;
        }
        seenTopics.add(topic.toLowerCase());
        toAdd.push({
          id: 'dev-' + Date.now() + '-' + Math.random().toString(16).slice(2, 6) + '-' + toAdd.length,
          name: name,
          topic: topic,
          channel: normalizeChannel(item.channel),
          confirmBeforeSwitch: Boolean(item.confirmBeforeSwitch),
        });
      });

      if (toAdd.length === 0) {
        showToast(t('toastImportEmpty'));
        return;
      }

      openConfirmModal({
        title: t('importConfirmTitle', { count: toAdd.length }),
        desc: t('importConfirmDesc', { skipped: skipped }),
        okLabel: t('btnConfirmImport'),
        danger: false,
        onConfirm: function () {
          toAdd.forEach(function (dev) {
            state.devices.push(dev);
            ensureRuntime(dev);
          });
          saveDevices();
          syncSubscriptions(false);
          renderSavedDevices();
          renderHome();
          showToast(t('toastImported', { count: toAdd.length }));
        },
      });
    };
    reader.readAsText(file);
  }

  function updateSetupGuideCommand() {
    var input = document.getElementById('setupTopicInput');
    var box = document.getElementById('setupCommandBox');
    if (!input || !box) return;
    box.textContent = buildSetupCommand(input.value);
  }

  // ── Share Setup Link, Code & QR (UTF-8 safe base64url) ──────────────────
  function toBase64Url(str) {
    var bytes = new TextEncoder().encode(str);
    var bin = '';
    for (var i = 0; i < bytes.length; i++) {
      bin += String.fromCharCode(bytes[i]);
    }
    return btoa(bin).replace(/\+/g, '-').replace(/\//g, '_').replace(/=+$/, '');
  }

  function fromBase64Url(b64u) {
    var b64 = String(b64u || '').replace(/-/g, '+').replace(/_/g, '/');
    while (b64.length % 4) b64 += '=';
    var bin = atob(b64);
    var bytes = new Uint8Array(bin.length);
    for (var i = 0; i < bin.length; i++) {
      bytes[i] = bin.charCodeAt(i);
    }
    return new TextDecoder().decode(bytes);
  }

  function buildSetupShareData() {
    var includeToken = Boolean(document.getElementById('shareIncludeTokenInput').checked);
    var payload = {
      v: 1,
      d: state.devices.map(function (dev) {
        return {
          n: dev.name,
          t: dev.topic,
          c: normalizeChannel(dev.channel),
          k: dev.confirmBeforeSwitch ? 1 : 0,
        };
      }),
    };
    if (includeToken && state.token) {
      payload.tk = state.token;
    }
    var encoded = toBase64Url(JSON.stringify(payload));
    var code = 'SKSC1:' + encoded;
    var link = PUBLIC_APP_URL + '#setup=' + encoded;
    return { code: code, link: link, encoded: encoded, hasToken: Boolean(payload.tk) };
  }

  function generateAndRenderShare() {
    var data = buildSetupShareData();
    state.lastShareCode = data.code;
    state.lastShareLink = data.link;

    var wrap = document.getElementById('shareOutputWrap');
    var frame = document.getElementById('shareQrFrame');
    var preview = document.getElementById('shareCodePreview');
    wrap.hidden = false;
    preview.textContent = data.link;

    frame.innerHTML = '';
    if (typeof window.qrcode === 'function') {
      try {
        var qr = window.qrcode(0, 'M');
        qr.addData(data.link);
        qr.make();
        frame.innerHTML = qr.createSvgTag(4, 2);
      } catch (_) {
        frame.textContent = 'QR unavailable — use Copy Link / Copy Code';
      }
    } else {
      frame.textContent = 'QR unavailable offline — use Copy Link / Copy Code';
    }
  }

  function extractEncodedSetup(raw) {
    var s = String(raw || '').trim();
    if (!s) return null;
    var hashIdx = s.indexOf('#setup=');
    if (hashIdx !== -1) {
      return s.slice(hashIdx + 7).split('&')[0].trim();
    }
    if (s.indexOf('SKSC1:') === 0) {
      return s.slice(6).trim();
    }
    return s;
  }

  function parseAndPromptSetupImport(rawInput) {
    var encoded = extractEncodedSetup(rawInput);
    if (!encoded) {
      showToast(t('toastSetupCodeInvalid'));
      return false;
    }
    var parsed;
    try {
      parsed = JSON.parse(fromBase64Url(encoded));
    } catch (_) {
      showToast(t('toastSetupCodeInvalid'));
      return false;
    }

    var rawDevices = parsed && Array.isArray(parsed.d) ? parsed.d : parsed && Array.isArray(parsed.devices) ? parsed.devices : null;
    if (!rawDevices) {
      showToast(t('toastSetupCodeInvalid'));
      return false;
    }

    var validDevices = [];
    var seen = new Set();
    rawDevices.forEach(function (item, idx) {
      if (!item || typeof item !== 'object') return;
      var name = String(item.n !== undefined ? item.n : item.name || '').trim().slice(0, 40);
      var topic = String(item.t !== undefined ? item.t : item.topic || '').trim().slice(0, 64);
      var channel = normalizeChannel(item.c !== undefined ? item.c : item.channel);
      var confirmFlag = Boolean(item.k !== undefined ? item.k : item.confirmBeforeSwitch);
      if (!name || !topic || /[\/+#\s]/.test(topic) || seen.has(topic.toLowerCase())) return;
      seen.add(topic.toLowerCase());
      validDevices.push({
        id: 'dev-' + Date.now() + '-' + idx + '-' + Math.random().toString(16).slice(2, 5),
        name: name,
        topic: topic,
        channel: channel,
        confirmBeforeSwitch: confirmFlag,
      });
    });

    var incomingToken = parsed.tk && typeof parsed.tk === 'string' ? parsed.tk.trim() : '';
    if (validDevices.length === 0 && !incomingToken) {
      showToast(t('toastSetupCodeInvalid'));
      return false;
    }

    openConfirmModal({
      title: t('setupImportConfirmTitle', {
        count: validDevices.length,
        withToken: incomingToken ? t('setupImportWithTokenTag') : '',
      }),
      desc: t('setupImportConfirmDesc'),
      okLabel: t('btnConfirmLoadSetup'),
      danger: false,
      onConfirm: function () {
        if (validDevices.length > 0) {
          state.devices = validDevices;
          saveDevices();
          state.runtime = {};
          state.devices.forEach(ensureRuntime);
          state.selectedTimerDeviceId = state.devices[0].id;
          state.selectedWifiDeviceId = state.devices[0].id;
        }
        if (incomingToken) {
          state.token = incomingToken;
          writeStorage(STORAGE_KEYS.token, incomingToken);
          var tokenInput = document.getElementById('flespiTokenInput');
          if (tokenInput) {
            tokenInput.value = incomingToken;
            tokenInput.type = 'password';
          }
        }
        var codeInput = document.getElementById('importSetupCodeInput');
        if (codeInput) codeInput.value = '';
        renderDeviceSelectors();
        renderSavedDevices();
        renderSettingsInfo();
        switchScreen('home');
        if (state.token) {
          connectBroker();
        } else {
          renderHome();
        }
        showToast(t('toastSetupLoaded', { count: validDevices.length }));
      },
    });
    return true;
  }

  function checkUrlSetupHash() {
    var hash = window.location.hash || '';
    if (hash.indexOf('#setup=') !== 0) return;
    var raw = hash;
    // Immediately clean setup payload from URL bar so token/code never lingers in history
    if (window.history && typeof window.history.replaceState === 'function') {
      try {
        window.history.replaceState(null, '', window.location.pathname + window.location.search);
      } catch (_) {}
    }
    parseAndPromptSetupImport(raw);
  }

  function copyString(text, successMsgKey) {
    if (!text) return;
    if (navigator.clipboard && typeof navigator.clipboard.writeText === 'function') {
      navigator.clipboard.writeText(text).then(
        function () {
          showToast(t(successMsgKey));
        },
        function () {
          fallbackCopyText(text, successMsgKey);
        }
      );
    } else {
      fallbackCopyText(text, successMsgKey);
    }
  }

  function copySetupCommand() {
    var box = document.getElementById('setupCommandBox');
    if (!box) return;
    copyString(box.textContent, 'setupGuideCopied');
  }

  function fallbackCopyText(text, successMsgKey) {
    var ta = document.createElement('textarea');
    ta.value = text;
    ta.setAttribute('readonly', '');
    ta.style.position = 'fixed';
    ta.style.opacity = '0';
    document.body.appendChild(ta);
    ta.select();
    try {
      document.execCommand('copy');
      showToast(t(successMsgKey || 'setupGuideCopied'));
    } catch (_) {
      // Ignore copy failure
    }
    document.body.removeChild(ta);
  }

  function deleteDevice(id) {
    var rt = state.runtime[id];
    if (rt) clearPendingForDevice(rt, null);
    delete state.runtime[id];
    state.devices = state.devices.filter(function (d) {
      return d.id !== id;
    });
    saveDevices();
    syncSubscriptions(false);
    if (document.getElementById('editingDeviceId').value === id) {
      resetDeviceForm();
    }
    renderDeviceSelectors();
    renderSavedDevices();
    renderHome();
    renderTimersScreen();
    renderWifiScreen();
    showToast(t('toastDeviceDeleted'));
  }

  // ── Shared Device Selectors (Timers & Wi-Fi screens) ────────────────────
  function renderDeviceSelectors() {
    ensureSelectedDevices();
    [
      { el: document.getElementById('timerDeviceSelect'), selected: state.selectedTimerDeviceId },
      { el: document.getElementById('wifiDeviceSelect'), selected: state.selectedWifiDeviceId },
    ].forEach(function (pair) {
      var sel = pair.el;
      if (!sel) return;
      sel.innerHTML = '';
      if (state.devices.length === 0) {
        var opt0 = document.createElement('option');
        opt0.value = '';
        opt0.textContent = t('emptyTitle');
        sel.appendChild(opt0);
        sel.disabled = true;
        return;
      }
      sel.disabled = false;
      state.devices.forEach(function (dev) {
        var opt = document.createElement('option');
        opt.value = dev.id;
        opt.textContent = dev.name + ' (' + dev.topic + ' · ' + normalizeChannel(dev.channel) + ')';
        if (dev.id === pair.selected) opt.selected = true;
        sel.appendChild(opt);
      });
    });

    // Populate Timer1..Timer16 slot selector
    var slotSel = document.getElementById('timerSlotSelect');
    if (slotSel && slotSel.children.length === 0) {
      for (var i = 1; i <= 16; i++) {
        var o = document.createElement('option');
        o.value = String(i);
        o.textContent = 'Timer ' + i;
        slotSel.appendChild(o);
      }
    }
  }

  // ── Hardware Timers (Tasmota Timer1..Timer16 over MQTT) ──────────────────
  function renderTimerDayButtons() {
    var grid = document.getElementById('timerDaysGrid');
    if (!grid) return;
    var labels = state.lang === 'hi' ? DAY_LABELS_HI : DAY_LABELS_EN;
    grid.innerHTML = '';
    for (var i = 0; i < 7; i++) {
      (function (idx) {
        var btn = document.createElement('button');
        btn.type = 'button';
        btn.className = 'day-btn' + (state.timerDays[idx] === '1' ? ' is-active' : '');
        btn.textContent = labels[idx];
        btn.addEventListener('click', function () {
          state.timerDays[idx] = state.timerDays[idx] === '1' ? '0' : '1';
          state.timerRepeat = 1;
          updatePresetChips();
          renderTimerDayButtons();
        });
        grid.appendChild(btn);
      })(i);
    }
    updatePresetChips();
  }

  function updatePresetChips() {
    var daysStr = state.timerDays.join('');
    document.getElementById('presetDailyBtn').classList.toggle('is-active', state.timerRepeat === 1 && daysStr === '1111111');
    document.getElementById('presetWeekdaysBtn').classList.toggle('is-active', state.timerRepeat === 1 && daysStr === '0111110');
    document.getElementById('presetOnceBtn').classList.toggle('is-active', state.timerRepeat === 0);
  }

  function formatDaysSummary(daysStr, repeat) {
    if (!repeat) return t('timerOnceBadge');
    if (daysStr === '1111111') return t('presetDaily');
    if (daysStr === '0111110') return t('presetWeekdays');
    var labels = state.lang === 'hi' ? DAY_LABELS_HI : DAY_LABELS_EN;
    var active = [];
    for (var i = 0; i < 7; i++) {
      if (daysStr && daysStr[i] === '1') active.push(labels[i]);
    }
    return active.length > 0 ? active.join(', ') : t('timerWeeklyBadge');
  }

  function publishSafe(topic, payload) {
    var client = state.mqttClient;
    if (!client || !client.connected || !navigator.onLine) return false;
    try {
      client.publish(topic, payload, { qos: 0, retain: false });
      return true;
    } catch (_) {
      return false;
    }
  }

  function readAllTimersForDevice(dev) {
    if (!dev || !state.mqttClient || !state.mqttClient.connected || !navigator.onLine) return;
    // Cancel any previous staggered poll
    state.timerPollTimers.forEach(function (id) {
      window.clearTimeout(id);
    });
    state.timerPollTimers = [];

    publishSafe(cmndTopic(dev.topic, 'Timers'), '');
    publishSafe(cmndTopic(dev.topic, 'Time'), '');

    for (var slot = 1; slot <= 16; slot++) {
      (function (s) {
        var tid = window.setTimeout(function () {
          publishSafe(cmndTopic(dev.topic, 'Timer' + s), '');
        }, s * 95);
        state.timerPollTimers.push(tid);
      })(slot);
    }
  }

  function findFreeTimerSlots(rt, needed) {
    var free = [];
    for (var slot = 1; slot <= 16; slot++) {
      var existing = rt.timers[slot];
      if (!existing || Number(existing.Enable) === 0) {
        free.push(slot);
        if (free.length === needed) break;
      }
    }
    return free;
  }

  function armTimerPending(rt, count) {
    if (rt.timerPendingTimer) {
      window.clearTimeout(rt.timerPendingTimer);
    }
    rt.timerPendingCount = count;
    rt.timerError = null;
    rt.timerPendingTimer = window.setTimeout(function () {
      rt.timerPendingTimer = null;
      if (rt.timerPendingCount > 0) {
        rt.timerPendingCount = 0;
        rt.timerError = t('errTimerTimeout');
        renderTimersScreen();
      }
    }, COMMAND_TIMEOUT_MS);
  }

  function handleTimerFormSubmit(e) {
    e.preventDefault();
    var dev = getDeviceById(state.selectedTimerDeviceId);
    var errEl = document.getElementById('timerFormError');
    if (!dev) return;

    var rt = ensureRuntime(dev);
    var check = isDeviceControllable(rt);
    if (!check.ok) {
      errEl.textContent = check.reason;
      errEl.hidden = false;
      return;
    }

    var daysStr = state.timerDays.join('');
    if (daysStr === '0000000') {
      errEl.textContent = t('errSelectDay');
      errEl.hidden = false;
      return;
    }

    var output = channelToOutputNumber(dev.channel);
    var isPair = document.getElementById('timerPairModeInput').checked;

    errEl.hidden = true;

    if (isPair) {
      var onTime = document.getElementById('timerOnTimeInput').value;
      var offTime = document.getElementById('timerOffTimeInput').value;
      if (!onTime || !offTime || onTime === offTime) {
        errEl.textContent = t('errSameTime');
        errEl.hidden = false;
        return;
      }
      var slots = findFreeTimerSlots(rt, 2);
      if (slots.length < 2) {
        errEl.textContent = t('errNoFreeSlots');
        errEl.hidden = false;
        return;
      }

      var onPayload = JSON.stringify({
        Enable: 1,
        Mode: 0,
        Time: onTime,
        Window: 0,
        Days: daysStr,
        Repeat: state.timerRepeat,
        Output: output,
        Action: 1,
      });
      var offPayload = JSON.stringify({
        Enable: 1,
        Mode: 0,
        Time: offTime,
        Window: 0,
        Days: daysStr,
        Repeat: state.timerRepeat,
        Output: output,
        Action: 0,
      });

      armTimerPending(rt, 2);
      publishSafe(cmndTopic(dev.topic, 'Timers'), '1');
      publishSafe(cmndTopic(dev.topic, 'Timer' + slots[0]), onPayload);
      window.setTimeout(function () {
        publishSafe(cmndTopic(dev.topic, 'Timer' + slots[1]), offPayload);
      }, 180);
      showToast(t('toastTimerPairSaved'));
    } else {
      var slot = parseInt(document.getElementById('timerSlotSelect').value, 10) || 1;
      var action = parseInt(document.getElementById('timerActionSelect').value, 10);
      var singleTime = document.getElementById('timerSingleTimeInput').value;
      if (!singleTime) return;

      var payload = JSON.stringify({
        Enable: 1,
        Mode: 0,
        Time: singleTime,
        Window: 0,
        Days: daysStr,
        Repeat: state.timerRepeat,
        Output: output,
        Action: action,
      });
      armTimerPending(rt, 1);
      publishSafe(cmndTopic(dev.topic, 'Timers'), '1');
      publishSafe(cmndTopic(dev.topic, 'Timer' + slot), payload);
      showToast(t('toastTimerSaved'));
    }
    renderTimersScreen();
  }

  function renderTimersScreen() {
    ensureSelectedDevices();
    var dev = getDeviceById(state.selectedTimerDeviceId);
    var clockEl = document.getElementById('timerDeviceClockVal');
    var statusEl = document.getElementById('timerDeviceStatusVal');
    var masterToggle = document.getElementById('timersMasterToggle');
    var offlineNote = document.getElementById('timerOfflineNote');
    var errEl = document.getElementById('timerFormError');
    var listEl = document.getElementById('savedTimersList');
    var countBadge = document.getElementById('timerCountBadge');
    var saveBtn = document.getElementById('saveTimerBtn');
    var syncBtn = document.getElementById('syncIstBtn');
    var loadBtn = document.getElementById('loadTimersBtn');
    if (!clockEl || !listEl) return;

    if (!dev) {
      clockEl.textContent = '—';
      statusEl.textContent = '—';
      masterToggle.disabled = true;
      saveBtn.disabled = true;
      syncBtn.disabled = true;
      loadBtn.disabled = true;
      listEl.innerHTML = '<p class="field-help">' + escapeHtml(t('emptyTitle')) + '</p>';
      countBadge.textContent = '0';
      return;
    }

    var rt = ensureRuntime(dev);
    var online = isDeviceControllable(rt).ok;
    clockEl.textContent = rt.deviceTime || '—';
    statusEl.textContent = online ? t('online') : t('offline');
    masterToggle.checked = Boolean(rt.timersEnabled);
    masterToggle.disabled = !online;
    saveBtn.disabled = !online;
    syncBtn.disabled = !online;
    loadBtn.disabled = !online;
    offlineNote.hidden = online;

    if (rt.timerError) {
      errEl.textContent = rt.timerError;
      errEl.hidden = false;
    }

    // List configured timers (1..16) — permanently cleared slots (00:00 + 0000000 days + Enable 0) stay hidden
    var configured = [];
    for (var slot = 1; slot <= 16; slot++) {
      var tm = rt.timers[slot];
      if (isTimerConfigured(tm)) {
        configured.push({ slot: slot, data: tm });
      }
    }

    var clearAllBtn = document.getElementById('clearAllTimersBtn');
    if (clearAllBtn) {
      clearAllBtn.hidden = configured.length === 0;
      clearAllBtn.disabled = !online;
    }

    countBadge.textContent = String(configured.length);
    listEl.innerHTML = '';

    if (configured.length === 0) {
      listEl.innerHTML = '<p class="field-help" style="margin:0">' + escapeHtml(t('timersEmpty')) + '</p>';
      return;
    }

    configured.forEach(function (entry) {
      var tm = entry.data;
      var enabled = Number(tm.Enable) === 1;
      var action = Number(tm.Action);
      var row = document.createElement('div');
      row.className = 'timer-row' + (enabled ? '' : ' is-disabled');

      var main = document.createElement('div');
      main.className = 'timer-main';

      var timeLine = document.createElement('div');
      timeLine.className = 'timer-time-line';
      var actionLabel = action === 1 ? t('actionOn') : action === 0 ? t('actionOff') : t('actionToggle');
      timeLine.innerHTML =
        '<span class="timer-slot-badge">T' + entry.slot + '</span>' +
        '<span class="timer-time">' + escapeHtml(tm.Time || '--:--') + '</span>' +
        '<span class="timer-action-badge" data-action="' + action + '">' + escapeHtml(actionLabel) + '</span>';

      var meta = document.createElement('p');
      meta.className = 'timer-meta';
      meta.textContent =
        formatDaysSummary(String(tm.Days || '0000000'), Number(tm.Repeat) === 1) +
        ' · CH' + (tm.Output || 1);

      main.appendChild(timeLine);
      main.appendChild(meta);

      var controls = document.createElement('div');
      controls.className = 'timer-controls';

      var toggle = document.createElement('input');
      toggle.type = 'checkbox';
      toggle.className = 'switch-input';
      toggle.checked = enabled;
      toggle.disabled = !online;
      toggle.addEventListener('change', function () {
        var next = Object.assign({}, tm, { Enable: toggle.checked ? 1 : 0 });
        armTimerPending(rt, 1);
        publishSafe(cmndTopic(dev.topic, 'Timer' + entry.slot), JSON.stringify(next));
      });

      var editBtn = document.createElement('button');
      editBtn.type = 'button';
      editBtn.className = 'chip-btn';
      editBtn.textContent = t('btnRename');
      editBtn.addEventListener('click', function () {
        document.getElementById('timerPairModeInput').checked = false;
        syncTimerModeFields();
        document.getElementById('timerSlotSelect').value = String(entry.slot);
        document.getElementById('timerActionSelect').value = String(action);
        document.getElementById('timerSingleTimeInput').value = tm.Time || '06:30';
        var ds = String(tm.Days || '1111111').padEnd(7, '0');
        state.timerDays = ds.slice(0, 7).split('');
        state.timerRepeat = Number(tm.Repeat) === 0 ? 0 : 1;
        renderTimerDayButtons();
        window.scrollTo({ top: 0, behavior: 'smooth' });
      });

      var clearBtn = document.createElement('button');
      clearBtn.type = 'button';
      clearBtn.className = 'chip-btn danger';
      clearBtn.disabled = !online;
      clearBtn.textContent = t('btnDeleteTimer');
      clearBtn.addEventListener('click', function () {
        if (!isDeviceControllable(rt).ok) return;
        openConfirmModal({
          title: t('confirmDeleteTimerTitle', { slot: entry.slot, time: tm.Time || '--:--' }),
          desc: t('confirmDeleteTimerDesc'),
          okLabel: t('btnDeleteTimer'),
          danger: true,
          onConfirm: function () {
            if (!isDeviceControllable(rt).ok) return;
            permanentlyDeleteTimer(dev, rt, entry.slot);
            renderTimersScreen();
            showToast(t('toastTimerDeleted'));
          },
        });
      });

      controls.appendChild(toggle);
      controls.appendChild(editBtn);
      controls.appendChild(clearBtn);

      row.appendChild(main);
      row.appendChild(controls);
      listEl.appendChild(row);
    });
  }

  function isTimerConfigured(tm) {
    if (!tm || typeof tm !== 'object') return false;
    if (Number(tm.Enable) === 1) return true;
    var hasTime = Boolean(tm.Time && tm.Time !== '00:00');
    var hasDays = Boolean(tm.Days && String(tm.Days) !== '0000000');
    return hasTime && hasDays;
  }

  function buildResetTimerPayload(output) {
    return JSON.stringify({
      Enable: 0,
      Mode: 0,
      Time: '00:00',
      Window: 0,
      Days: '0000000',
      Repeat: 0,
      Output: output || 1,
      Action: 0,
    });
  }

  function permanentlyDeleteTimer(dev, rt, slot) {
    var output = channelToOutputNumber(dev.channel);
    armTimerPending(rt, 1);
    publishSafe(cmndTopic(dev.topic, 'Timer' + slot), buildResetTimerPayload(output));
    // Also mark locally wiped immediately so stale pre-echo reads never restore it
    rt.timers[slot] = {
      Enable: 0,
      Mode: 0,
      Time: '00:00',
      Window: 0,
      Days: '0000000',
      Repeat: 0,
      Output: output,
      Action: 0,
    };
  }

  function clearAllTimersForSelectedDevice() {
    var dev = getDeviceById(state.selectedTimerDeviceId);
    if (!dev) return;
    var rt = ensureRuntime(dev);
    if (!isDeviceControllable(rt).ok) return;

    var slots = [];
    for (var s = 1; s <= 16; s++) {
      if (isTimerConfigured(rt.timers[s])) slots.push(s);
    }
    if (slots.length === 0) return;

    openConfirmModal({
      title: t('confirmClearAllTimersTitle', { count: slots.length }),
      desc: t('confirmClearAllTimersDesc'),
      okLabel: t('btnClearAllTimers'),
      danger: true,
      onConfirm: function () {
        if (!isDeviceControllable(rt).ok) return;
        var output = channelToOutputNumber(dev.channel);
        armTimerPending(rt, slots.length);
        slots.forEach(function (slot, idx) {
          window.setTimeout(function () {
            publishSafe(cmndTopic(dev.topic, 'Timer' + slot), buildResetTimerPayload(output));
          }, idx * 140);
          rt.timers[slot] = {
            Enable: 0,
            Mode: 0,
            Time: '00:00',
            Window: 0,
            Days: '0000000',
            Repeat: 0,
            Output: output,
            Action: 0,
          };
        });
        renderTimersScreen();
        showToast(t('toastAllTimersCleared'));
      },
    });
  }

  function syncTimerModeFields() {
    var isPair = document.getElementById('timerPairModeInput').checked;
    document.getElementById('timerPairFields').hidden = !isPair;
    document.getElementById('timerSingleFields').hidden = isPair;
  }

  // ── Wi-Fi Info, Scan & Update (Over MQTT when Online) ───────────────────
  function refreshWifiStatus(dev) {
    if (!dev || !state.mqttClient || !state.mqttClient.connected || !navigator.onLine) return;
    publishSafe(cmndTopic(dev.topic, 'Status'), '5');
    publishSafe(cmndTopic(dev.topic, 'Status'), '11');
  }

  function triggerWifiScan() {
    var dev = getDeviceById(state.selectedWifiDeviceId);
    if (!dev) return;
    var rt = ensureRuntime(dev);
    var check = isDeviceControllable(rt);
    if (!check.ok) {
      rt.wifiScan.error = check.reason;
      renderWifiScreen();
      return;
    }

    stopWifiScanTimer(rt);
    rt.wifiScan.scanning = true;
    rt.wifiScan.error = null;
    rt.wifiScan.timer = window.setTimeout(function () {
      rt.wifiScan.timer = null;
      if (rt.wifiScan.scanning) {
        rt.wifiScan.scanning = false;
        rt.wifiScan.error = t('wifiScanTimeout');
        renderWifiScreen();
      }
    }, WIFI_SCAN_TIMEOUT_MS);

    publishSafe(cmndTopic(dev.topic, 'WiFiScan'), '1');
    renderWifiScreen();
  }

  function handleWifiConfigSubmit(e) {
    e.preventDefault();
    var dev = getDeviceById(state.selectedWifiDeviceId);
    var errEl = document.getElementById('wifiFormError');
    if (!dev) return;

    var rt = ensureRuntime(dev);
    var check = isDeviceControllable(rt);
    if (!check.ok) {
      errEl.textContent = check.reason;
      errEl.hidden = false;
      return;
    }

    var slot = document.getElementById('wifiSlotSelect').value === '1' ? '1' : '2';
    var ssid = document.getElementById('wifiSsidInput').value.trim();
    var pass = document.getElementById('wifiPassInput').value;

    if (!ssid) {
      errEl.textContent = t('errWifiSsidRequired');
      errEl.hidden = false;
      return;
    }
    if (ssid.indexOf(';') !== -1 || pass.indexOf(';') !== -1) {
      errEl.textContent = t('errWifiSemicolon');
      errEl.hidden = false;
      return;
    }
    errEl.hidden = true;

    function sendCredentials() {
      var cmd = 'SSId' + slot + ' ' + ssid + '; Password' + slot + ' ' + pass;
      publishSafe(cmndTopic(dev.topic, 'Backlog'), cmd);
      // Immediately clear password from input (never saved or logged!)
      document.getElementById('wifiPassInput').value = '';
      document.getElementById('wifiPassInput').type = 'password';
      document.getElementById('toggleWifiPassBtn').textContent = t('btnShow');
      showToast(t('toastWifiSent'));
    }

    if (slot === '1') {
      openConfirmModal({
        title: t('confirmPrimaryWifiTitle'),
        desc: t('confirmPrimaryWifiDesc', { ssid: ssid }),
        okLabel: t('btnConfirmApplyWifi'),
        danger: true,
        onConfirm: sendCredentials,
      });
    } else {
      sendCredentials();
    }
  }

  function renderWifiScreen() {
    ensureSelectedDevices();
    var dev = getDeviceById(state.selectedWifiDeviceId);
    var ssidVal = document.getElementById('wifiCurrentSsidVal');
    var sigVal = document.getElementById('wifiCurrentSignalVal');
    var ipVal = document.getElementById('wifiCurrentIpVal');
    var chVal = document.getElementById('wifiCurrentChannelVal');
    var scanBtn = document.getElementById('scanWifiBtn');
    var refreshBtn = document.getElementById('refreshWifiBtn');
    var saveBtn = document.getElementById('saveWifiBtn');
    var scanErr = document.getElementById('wifiScanError');
    var scanList = document.getElementById('wifiScanList');
    if (!ssidVal || !scanList) return;

    if (!dev) {
      ssidVal.textContent = '—';
      sigVal.textContent = '—';
      ipVal.textContent = '—';
      chVal.textContent = '—';
      scanBtn.disabled = true;
      refreshBtn.disabled = true;
      saveBtn.disabled = true;
      scanList.innerHTML = '<p class="field-help">' + escapeHtml(t('emptyTitle')) + '</p>';
      return;
    }

    var rt = ensureRuntime(dev);
    var online = isDeviceControllable(rt).ok;
    ssidVal.textContent = rt.wifi.ssid || '—';
    sigVal.textContent =
      rt.wifi.rssi !== null && !Number.isNaN(rt.wifi.rssi)
        ? rt.wifi.rssi + '%' + (rt.wifi.signal !== null && !Number.isNaN(rt.wifi.signal) ? ' (' + rt.wifi.signal + ' dBm)' : '')
        : '—';
    ipVal.textContent = rt.wifi.ip || '—';
    chVal.textContent = rt.wifi.channel || '—';

    refreshBtn.disabled = !online;
    saveBtn.disabled = !online;
    scanBtn.disabled = !online || rt.wifiScan.scanning;
    scanBtn.innerHTML = rt.wifiScan.scanning
      ? '<span class="spin-inline" aria-hidden="true"></span><span>' + escapeHtml(t('btnScanningWifi')) + '</span>'
      : escapeHtml(t('btnScanWifi'));

    if (rt.wifiScan.error) {
      scanErr.textContent = rt.wifiScan.error;
      scanErr.hidden = false;
    } else {
      scanErr.hidden = true;
    }

    scanList.innerHTML = '';
    if (rt.wifiScan.results.length === 0) {
      if (!rt.wifiScan.scanning) {
        scanList.innerHTML = '<p class="field-help" style="margin:0">' + escapeHtml(t('wifiScanEmpty')) + '</p>';
      }
      return;
    }

    rt.wifiScan.results.forEach(function (net) {
      var btn = document.createElement('button');
      btn.type = 'button';
      btn.className = 'wifi-item';

      var info = document.createElement('span');
      info.innerHTML =
        '<span class="wifi-ssid">' + escapeHtml(net.ssid) + '</span>' +
        '<span class="wifi-meta">' + escapeHtml(net.encryption || 'Wi-Fi') +
        (net.channel ? ' · CH ' + escapeHtml(net.channel) : '') +
        (net.signal ? ' · ' + escapeHtml(net.signal) + ' dBm' : '') +
        '</span>';

      var sig = document.createElement('span');
      sig.className = 'wifi-signal-wrap';
      var bars = [20, 45, 70, 90]
        .map(function (thr, idx) {
          var h = 5 + idx * 3;
          return '<span class="signal-bar' + (net.rssi >= thr ? ' is-on' : '') + '" style="height:' + h + 'px"></span>';
        })
        .join('');
      sig.innerHTML = '<span class="signal-bars">' + bars + '</span><span>' + net.rssi + '%</span>';

      btn.appendChild(info);
      btn.appendChild(sig);
      btn.addEventListener('click', function () {
        document.getElementById('wifiSsidInput').value = net.ssid;
        document.getElementById('wifiPassInput').focus();
      });
      scanList.appendChild(btn);
    });
  }

  // ── Navigation ──────────────────────────────────────────────────────────
  function switchScreen(name) {
    state.screen = name;
    document.querySelectorAll('.screen').forEach(function (sec) {
      sec.classList.toggle('is-active', sec.id === 'screen-' + name);
    });
    document.querySelectorAll('.nav-btn').forEach(function (btn) {
      var active = btn.getAttribute('data-nav') === name;
      btn.classList.toggle('is-active', active);
      if (active) btn.setAttribute('aria-current', 'page');
      else btn.removeAttribute('aria-current');
    });
    window.scrollTo({ top: 0, behavior: 'smooth' });
    if (name === 'timers') {
      renderDeviceSelectors();
      renderTimersScreen();
      var tDev = getDeviceById(state.selectedTimerDeviceId);
      if (tDev && state.connectionStatus === 'connected') readAllTimersForDevice(tDev);
    } else if (name === 'wifi') {
      renderDeviceSelectors();
      renderWifiScreen();
      var wDev = getDeviceById(state.selectedWifiDeviceId);
      if (wDev && state.connectionStatus === 'connected') refreshWifiStatus(wDev);
    }
  }

  // ── Modal & Toast ───────────────────────────────────────────────────────
  function openConfirmModal(opts) {
    state.modalAction = opts.onConfirm;
    document.getElementById('confirmModalTitle').textContent = opts.title;
    document.getElementById('confirmModalDesc').textContent = opts.desc;
    document.getElementById('confirmModalCancel').textContent = t('btnCancel');
    var okBtn = document.getElementById('confirmModalOk');
    okBtn.textContent = opts.okLabel;
    okBtn.className = 'btn ' + (opts.danger ? 'btn-danger' : 'btn-primary');
    okBtn.style.flex = '1';
    document.getElementById('confirmModal').classList.add('is-open');
  }

  function closeConfirmModal() {
    state.modalAction = null;
    document.getElementById('confirmModal').classList.remove('is-open');
  }

  function showToast(message) {
    var el = document.getElementById('toast');
    if (!el) return;
    el.textContent = message;
    el.classList.add('is-visible');
    if (state.toastTimer) window.clearTimeout(state.toastTimer);
    state.toastTimer = window.setTimeout(function () {
      el.classList.remove('is-visible');
    }, 2800);
  }

  function escapeHtml(str) {
    return String(str)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;');
  }

  // ── Event Binding ───────────────────────────────────────────────────────
  function bindEvents() {
    // Bottom nav
    document.querySelectorAll('.nav-btn').forEach(function (btn) {
      btn.addEventListener('click', function () {
        switchScreen(btn.getAttribute('data-nav'));
      });
    });

    // Header actions
    document.getElementById('langToggleBtn').addEventListener('click', function () {
      applyLanguage(state.lang === 'en' ? 'hi' : 'en');
    });

    document.getElementById('headerConnPill').addEventListener('click', function () {
      if (!state.token || state.connectionStatus === 'auth_error') {
        switchScreen('settings');
      } else if (state.connectionStatus === 'disconnected' && navigator.onLine) {
        connectBroker();
      } else {
        switchScreen('settings');
      }
    });

    // Device form & Setup guide
    document.getElementById('deviceForm').addEventListener('submit', handleDeviceFormSubmit);
    document.getElementById('deviceFormCancel').addEventListener('click', resetDeviceForm);
    document.getElementById('editDeleteDeviceBtn').addEventListener('click', function () {
      var id = document.getElementById('editingDeviceId').value.trim();
      var dev = getDeviceById(id);
      if (!dev) return;
      openConfirmModal({
        title: t('confirmDeleteTitle', { name: dev.name }),
        desc: t('confirmDeleteDesc'),
        okLabel: t('btnConfirmDelete'),
        danger: true,
        onConfirm: function () {
          deleteDevice(dev.id);
        },
      });
    });
    document.getElementById('runAutoFixBtn').addEventListener('click', function () {
      runAutoDiagnostics(true);
    });
    document.getElementById('setupTopicInput').addEventListener('input', updateSetupGuideCommand);
    document.getElementById('copySetupCmdBtn').addEventListener('click', copySetupCommand);
    updateSetupGuideCommand();

    // Timers screen events
    document.getElementById('timerDeviceSelect').addEventListener('change', function (e) {
      state.selectedTimerDeviceId = e.target.value;
      renderTimersScreen();
      var dev = getDeviceById(state.selectedTimerDeviceId);
      if (dev && isDeviceControllable(ensureRuntime(dev)).ok) readAllTimersForDevice(dev);
    });
    document.getElementById('timersMasterToggle').addEventListener('change', function (e) {
      var dev = getDeviceById(state.selectedTimerDeviceId);
      if (!dev || !isDeviceControllable(ensureRuntime(dev)).ok) {
        e.target.checked = Boolean(dev && ensureRuntime(dev).timersEnabled);
        return;
      }
      publishSafe(cmndTopic(dev.topic, 'Timers'), e.target.checked ? '1' : '0');
    });
    document.getElementById('syncIstBtn').addEventListener('click', function () {
      var dev = getDeviceById(state.selectedTimerDeviceId);
      if (!dev || !isDeviceControllable(ensureRuntime(dev)).ok) return;
      publishSafe(cmndTopic(dev.topic, 'Timezone'), '+5:30');
      window.setTimeout(function () {
        publishSafe(cmndTopic(dev.topic, 'Time'), '');
      }, 220);
      showToast(t('toastIstSynced'));
    });
    document.getElementById('loadTimersBtn').addEventListener('click', function () {
      var dev = getDeviceById(state.selectedTimerDeviceId);
      if (dev && isDeviceControllable(ensureRuntime(dev)).ok) readAllTimersForDevice(dev);
    });
    document.getElementById('clearAllTimersBtn').addEventListener('click', clearAllTimersForSelectedDevice);
    document.getElementById('timerPairModeInput').addEventListener('change', syncTimerModeFields);
    document.getElementById('presetDailyBtn').addEventListener('click', function () {
      state.timerDays = ['1', '1', '1', '1', '1', '1', '1'];
      state.timerRepeat = 1;
      renderTimerDayButtons();
    });
    document.getElementById('presetWeekdaysBtn').addEventListener('click', function () {
      state.timerDays = ['0', '1', '1', '1', '1', '1', '0'];
      state.timerRepeat = 1;
      renderTimerDayButtons();
    });
    document.getElementById('presetOnceBtn').addEventListener('click', function () {
      state.timerRepeat = 0;
      renderTimerDayButtons();
    });
    document.getElementById('timerForm').addEventListener('submit', handleTimerFormSubmit);
    syncTimerModeFields();

    // Wi-Fi screen events
    document.getElementById('wifiDeviceSelect').addEventListener('change', function (e) {
      state.selectedWifiDeviceId = e.target.value;
      renderWifiScreen();
      var dev = getDeviceById(state.selectedWifiDeviceId);
      if (dev && state.connectionStatus === 'connected') refreshWifiStatus(dev);
    });
    document.getElementById('refreshWifiBtn').addEventListener('click', function () {
      var dev = getDeviceById(state.selectedWifiDeviceId);
      if (dev) refreshWifiStatus(dev);
    });
    document.getElementById('scanWifiBtn').addEventListener('click', triggerWifiScan);
    document.getElementById('wifiSlotSelect').addEventListener('change', function (e) {
      document.getElementById('wifiPrimaryWarnBox').hidden = e.target.value !== '1';
    });
    document.getElementById('toggleWifiPassBtn').addEventListener('click', function () {
      var wp = document.getElementById('wifiPassInput');
      var show = wp.type === 'password';
      wp.type = show ? 'text' : 'password';
      document.getElementById('toggleWifiPassBtn').textContent = show ? t('btnHide') : t('btnShow');
    });
    document.getElementById('wifiConfigForm').addEventListener('submit', handleWifiConfigSubmit);

    // Share Setup Link, Code & QR
    document.getElementById('shareIncludeTokenInput').addEventListener('change', function (e) {
      document.getElementById('shareTokenWarnBox').hidden = !e.target.checked;
      // Regenerate automatically if share output is already open
      if (!document.getElementById('shareOutputWrap').hidden) {
        generateAndRenderShare();
      }
    });
    document.getElementById('generateShareBtn').addEventListener('click', generateAndRenderShare);
    document.getElementById('copyShareLinkBtn').addEventListener('click', function () {
      copyString(state.lastShareLink, 'toastShareLinkCopied');
    });
    document.getElementById('copyShareCodeBtn').addEventListener('click', function () {
      copyString(state.lastShareCode, 'toastShareCodeCopied');
    });
    document.getElementById('loadSetupCodeBtn').addEventListener('click', function () {
      parseAndPromptSetupImport(document.getElementById('importSetupCodeInput').value);
    });

    // Export / Import backup
    document.getElementById('exportDevicesBtn').addEventListener('click', exportDevices);
    var importInput = document.getElementById('importDevicesInput');
    document.getElementById('importDevicesBtn').addEventListener('click', function () {
      importInput.value = '';
      importInput.click();
    });
    importInput.addEventListener('change', function () {
      if (importInput.files && importInput.files[0]) {
        handleImportFile(importInput.files[0]);
      }
    });

    // Settings: token form (masked input, never logged)
    var tokenInput = document.getElementById('flespiTokenInput');
    var visBtn = document.getElementById('toggleTokenVisBtn');
    if (state.token) {
      tokenInput.value = state.token;
    }

    visBtn.addEventListener('click', function () {
      var show = tokenInput.type === 'password';
      tokenInput.type = show ? 'text' : 'password';
      visBtn.textContent = show ? t('btnHide') : t('btnShow');
    });

    document.getElementById('tokenForm').addEventListener('submit', function (e) {
      e.preventDefault();
      var entered = tokenInput.value.trim();
      if (!entered) {
        showToast(t('toastTokenEmpty'));
        return;
      }
      state.token = entered;
      writeStorage(STORAGE_KEYS.token, entered);
      tokenInput.type = 'password';
      visBtn.textContent = t('btnShow');
      renderSettingsInfo();
      showToast(t('toastTokenSaved'));
      connectBroker();
    });

    document.getElementById('removeTokenBtn').addEventListener('click', function () {
      openConfirmModal({
        title: t('btnRemoveToken'),
        desc: t('btnRemoveTokenConfirm'),
        okLabel: t('btnRemoveToken'),
        danger: true,
        onConfirm: function () {
          state.token = '';
          tokenInput.value = '';
          tokenInput.type = 'password';
          visBtn.textContent = t('btnShow');
          removeStorage(STORAGE_KEYS.token);
          disconnectBroker('no_token');
          renderSettingsInfo();
          showToast(t('toastTokenRemoved'));
        },
      });
    });

    // Theme & Language segmented controls
    document.getElementById('themeLightBtn').addEventListener('click', function () {
      applyTheme('light');
    });
    document.getElementById('themeDarkBtn').addEventListener('click', function () {
      applyTheme('dark');
    });
    document.getElementById('langEnBtn').addEventListener('click', function () {
      applyLanguage('en');
    });
    document.getElementById('langHiBtn').addEventListener('click', function () {
      applyLanguage('hi');
    });

    // Modal controls
    document.getElementById('confirmModalCancel').addEventListener('click', closeConfirmModal);
    document.getElementById('confirmModalOk').addEventListener('click', function () {
      var fn = state.modalAction;
      closeConfirmModal();
      if (typeof fn === 'function') fn();
    });
    document.getElementById('confirmModal').addEventListener('click', function (e) {
      if (e.target === e.currentTarget) closeConfirmModal();
    });
    document.addEventListener('keydown', function (e) {
      if (e.key === 'Escape') closeConfirmModal();
    });

    // Browser online / offline detection
    window.addEventListener('online', function () {
      if (state.token) {
        connectBroker();
      } else {
        setConnectionStatus('no_token');
      }
    });

    window.addEventListener('offline', function () {
      disconnectBroker('no_internet');
    });

    // PWA install prompt (Android Chrome / Edge)
    window.addEventListener('beforeinstallprompt', function (e) {
      e.preventDefault();
      state.deferredInstallPrompt = e;
      document.getElementById('installBtnWrap').hidden = false;
    });

    document.getElementById('installPwaBtn').addEventListener('click', function () {
      if (!state.deferredInstallPrompt) return;
      state.deferredInstallPrompt.prompt();
      state.deferredInstallPrompt.userChoice.finally(function () {
        state.deferredInstallPrompt = null;
        document.getElementById('installBtnWrap').hidden = true;
      });
    });

    // Register versioned Service Worker with update detection
    if ('serviceWorker' in navigator && navigator.serviceWorker) {
      navigator.serviceWorker.addEventListener('controllerchange', function () {
        if (!state.swReloading) {
          state.swReloading = true;
          window.location.reload();
        }
      });

      window.addEventListener('load', function () {
        navigator.serviceWorker
          .register('./sw.js', { updateViaCache: 'none' })
          .then(function (reg) {
            if (reg.waiting && navigator.serviceWorker.controller) {
              state.waitingWorker = reg.waiting;
              renderUpdateBanner();
            }
            reg.addEventListener('updatefound', function () {
              var newWorker = reg.installing;
              if (!newWorker) return;
              newWorker.addEventListener('statechange', function () {
                if (newWorker.state === 'installed' && navigator.serviceWorker.controller) {
                  state.waitingWorker = newWorker;
                  renderUpdateBanner();
                }
              });
            });
            document.addEventListener('visibilitychange', function () {
              if (document.visibilityState === 'visible') {
                reg.update().catch(function () {});
              }
            });
            reg.update().catch(function () {});
          })
          .catch(function () {
            // Non-fatal in non-HTTPS local preview contexts
          });
      });
    }
  }

  // ── Bootstrap ───────────────────────────────────────────────────────────
  function init() {
    loadInitialState();
    applyTheme(state.theme);
    bindEvents();
    applyLanguage(state.lang);

    // Connect automatically if token is already saved
    if (!state.token) {
      setConnectionStatus('no_token');
    } else if (!navigator.onLine) {
      setConnectionStatus('no_internet');
    } else {
      connectBroker();
    }

    // Refresh only "Last updated" timestamps every 5 seconds (keeps focus & animations intact)
    state.clockTimer = window.setInterval(function () {
      if (state.screen !== 'home') return;
      document.querySelectorAll('.updated-text[data-device-id]').forEach(function (el) {
        var id = el.getAttribute('data-device-id');
        var rt = state.runtime[id];
        if (rt) {
          el.textContent = formatUpdatedTime(rt.lastUpdated);
        }
      });
    }, 5000);

    // Safe global error guard (never logs tokens)
    window.addEventListener('error', function () {
      state.runtimeErrorCount += 1;
      clearAllPending(null);
    });
    window.addEventListener('unhandledrejection', function () {
      state.runtimeErrorCount += 1;
    });
    // Auto-resume connection cleanly when returning to app from phone lock/background
    document.addEventListener('visibilitychange', function () {
      if (
        document.visibilityState === 'visible' &&
        state.token &&
        navigator.onLine &&
        state.connectionStatus !== 'connected' &&
        state.connectionStatus !== 'connecting' &&
        state.connectionStatus !== 'auth_error'
      ) {
        connectBroker();
      }
    });

    runAutoDiagnostics(false);
    checkUrlSetupHash();
  }

  if (document.readyState === 'loading') {
    document.addEventListener('DOMContentLoaded', init);
  } else {
    init();
  }
})();
