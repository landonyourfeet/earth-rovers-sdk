/*
 *  These procedures use Agora Video Call SDK for Web to enable local and remote
 *  users to join and leave a Video Call channel managed by Agora Platform.
 */

/*
 *  Create an {@link https://docs.agora.io/en/Video/API%20Reference/web_ng/interfaces/iagorartcclient.html|AgoraRTCClient} instance.
 *
 * @param {string} mode - The {@link https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/clientconfig.html#mode| streaming algorithm} used by Agora SDK.
 * @param  {string} codec - The {@link https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/clientconfig.html#codec| client codec} used by the browser.
 */
var client;

/*
 * Clear the video and audio tracks used by `client` on initiation.
 */
var localTracks = {
  videoTrack: null,
  audioTrack: null,
};

/*
 * On initiation no users are connected.
 */
var remoteUsers = {};

/*
 * Subscription queue to serialize subscribe calls (prevents WebRTC negotiation conflicts)
 */
var subscriptionQueue = [];
var isProcessingSubscription = false;

/*
 * On initiation. `client` is not attached to any project or channel for any specific user.
 */
var options = {
  appid: null,
  channel: null,
  uid: null,
  token: null,
};

// you can find all the agora preset video profiles here https://docs.agora.io/en/Voice/API%20Reference/web_ng/globals.html#videoencoderconfigurationpreset
var videoProfiles = [
  {
    label: "360p_7",
    detail: "480×360, 15fps, 320Kbps",
    value: "360p_7",
  },
  {
    label: "360p_8",
    detail: "480×360, 30fps, 490Kbps",
    value: "360p_8",
  },
  {
    label: "480p_1",
    detail: "640×480, 15fps, 500Kbps",
    value: "480p_1",
  },
  {
    label: "480p_2",
    detail: "640×480, 30fps, 1000Kbps",
    value: "480p_2",
  },
  {
    label: "720p_1",
    detail: "1280×720, 15fps, 1130Kbps",
    value: "720p_1",
  },
  {
    label: "720p_2",
    detail: "1280×720, 30fps, 2000Kbps",
    value: "720p_2",
  },
  {
    label: "1080p_1",
    detail: "1920×1080, 15fps, 2080Kbps",
    value: "1080p_1",
  },
  {
    label: "1080p_2",
    detail: "1920×1080, 30fps, 3000Kbps",
    value: "1080p_2",
  },
];
var curVideoProfile;
AgoraRTC.onAutoplayFailed = () => {
  alert("click to start autoplay!");
};
AgoraRTC.onMicrophoneChanged = async (changedDevice) => {
  // When plugging in a device, switch to a device that is newly plugged in.
  if (changedDevice.state === "ACTIVE") {
    localTracks.audioTrack.setDevice(changedDevice.device.deviceId);
    // Switch to an existing device when the current device is unplugged.
  } else if (
    changedDevice.device.label === localTracks.audioTrack.getTrackLabel()
  ) {
    const oldMicrophones = await AgoraRTC.getMicrophones();
    oldMicrophones[0] &&
      localTracks.audioTrack.setDevice(oldMicrophones[0].deviceId);
  }
};
AgoraRTC.onCameraChanged = async (changedDevice) => {
  // When plugging in a device, switch to a device that is newly plugged in.
  if (changedDevice.state === "ACTIVE") {
    localTracks.videoTrack.setDevice(changedDevice.device.deviceId);
    // Switch to an existing device when the current device is unplugged.
  } else if (
    changedDevice.device.label === localTracks.videoTrack.getTrackLabel()
  ) {
    const oldCameras = await AgoraRTC.getCameras();
    oldCameras[0] && localTracks.videoTrack.setDevice(oldCameras[0].deviceId);
  }
};
async function initDevices() {
  mics = await AgoraRTC.getMicrophones();
  const audioTrackLabel = localTracks.audioTrack.getTrackLabel();
  currentMic = mics.find((item) => item.label === audioTrackLabel);
  $(".mic-input").val(currentMic.label);
  $(".mic-list").empty();
  mics.forEach((mic) => {
    $(".mic-list").append(`<a class="dropdown-item" href="#">${mic.label}</a>`);
  });

  cams = await AgoraRTC.getCameras();
  const videoTrackLabel = localTracks.videoTrack.getTrackLabel();
  currentCam = cams.find((item) => item.label === videoTrackLabel);
  $(".cam-input").val(currentCam.label);
  $(".cam-list").empty();
  cams.forEach((cam) => {
    $(".cam-list").append(`<a class="dropdown-item" href="#">${cam.label}</a>`);
  });
}
async function switchCamera(label) {
  currentCam = cams.find((cam) => cam.label === label);
  $(".cam-input").val(currentCam.label);
  // switch device of local video track.
  await localTracks.videoTrack.setDevice(currentCam.deviceId);
}
async function switchMicrophone(label) {
  currentMic = mics.find((mic) => mic.label === label);
  $(".mic-input").val(currentMic.label);
  // switch device of local audio track.
  await localTracks.audioTrack.setDevice(currentMic.deviceId);
}
function initVideoProfiles() {
  videoProfiles.forEach((profile) => {
    $(".profile-list").append(
      `<a class="dropdown-item" label="${profile.label}" href="#">${profile.label}: ${profile.detail}</a>`
    );
  });
  curVideoProfile = videoProfiles.find((item) => item.label == "480p_1");
  $(".profile-input").val(`${curVideoProfile.detail}`);
}
async function changeVideoProfile(label) {
  curVideoProfile = videoProfiles.find((profile) => profile.label === label);
  $(".profile-input").val(`${curVideoProfile.detail}`);
  // change the local video track`s encoder configuration
  localTracks.videoTrack &&
    (await localTracks.videoTrack.setEncoderConfiguration(
      curVideoProfile.value
    ));
}

/*
 * When this page is called with parameters in the URL, this procedure
 * attempts to join a Video Call channel using those parameters.
 */
$(() => {
  initVideoProfiles();
  $(".profile-list").delegate("a", "click", function (e) {
    changeVideoProfile(this.getAttribute("label"));
  });
  var urlParams = new URL(location.href).searchParams;
  options.appid = urlParams.get("appid");
  options.channel = urlParams.get("channel");
  options.token = urlParams.get("token");
  options.uid = urlParams.get("uid");
  if (options.appid && options.channel) {
    $("#uid").val(options.uid);
    $("#appid").val(options.appid);
    $("#token").val(options.token);
    $("#channel").val(options.channel);
    $("#join-form").submit();
  }
});

/*
 * When a user clicks Join or Leave in the HTML form, this procedure gathers the information
 * entered in the form and calls join asynchronously. The UI is updated to match the options entered
 * by the user.
 */
$("#join-form").submit(async function (e) {
  e.preventDefault();
  $("#join").attr("disabled", true);
  try {
    client = AgoraRTC.createClient({
      mode: "rtc",
      codec: getCodec(),
    });
    options.channel = $("#channel").val();
    options.uid = Number($("#uid").val());
    options.appid = $("#appid").val();
    options.token = $("#token").val();
    await join();
    if (options.token) {
      $("#success-alert-with-token").css("display", "block");
    } else {
      $("#success-alert a").attr(
        "href",
        `index.html?appid=${options.appid}&channel=${options.channel}&token=${options.token}`
      );
      $("#success-alert").css("display", "block");
    }
  } catch (error) {
    console.error(error);
  } finally {
    $("#leave").attr("disabled", false);
  }
});

/*
 * Called when a user clicks Leave in order to exit a channel.
 */
$("#leave").click(function (e) {
  leave();
});
$("#agora-collapse").on("show.bs.collapse	", function () {
  initDevices();
});
$(".cam-list").delegate("a", "click", function (e) {
  switchCamera(this.text);
});
$(".mic-list").delegate("a", "click", function (e) {
  switchMicrophone(this.text);
});

/*
 * Join a channel, then create local video and audio tracks and publish them to the channel.
 */
async function join() {
  // Add an event listener to play remote tracks when remote user publishes.
  client.on("user-published", handleUserPublished);
  client.on("user-unpublished", handleUserUnpublished);
  options.uid = await client.join(
    options.appid,
    options.channel,
    options.token || null,
    options.uid || null
  );
  $("#captured-frames").css("display", DEBUG_MODE ? "block" : "none");
}

/*
 * Stop all local and remote tracks then leave the channel.
 */
async function leave() {
  for (trackName in localTracks) {
    var track = localTracks[trackName];
    if (track) {
      track.stop();
      track.close();
      localTracks[trackName] = undefined;
    }
  }

  // Remove remote users and player views.
  remoteUsers = {};
  // Clear subscription queue
  subscriptionQueue = [];
  isProcessingSubscription = false;
  $("#remote-playerlist").html("");

  // leave the channel
  await client.leave();
  $("#local-player-name").text("");
  $("#join").attr("disabled", false);
  $("#leave").attr("disabled", true);
  $("#joined-setup").css("display", "none");
  console.log("client leaves channel success");
}

/*
 * Process subscription queue one at a time to prevent WebRTC negotiation conflicts
 */
async function processSubscriptionQueue() {
  if (isProcessingSubscription || subscriptionQueue.length === 0) {
    return;
  }

  isProcessingSubscription = true;

  while (subscriptionQueue.length > 0) {
    const { user, mediaType, resolve, reject } = subscriptionQueue.shift();
    const uid = user.uid;

    try {
      console.log(`Processing subscription for ${uid} ${mediaType}`);
      await client.subscribe(user, mediaType);
      console.log(`subscribe success for ${uid} ${mediaType}`);

      if (mediaType === "video") {
        const playerWidth =
          uid === 1001 ? "540px" : uid === 1000 ? "1024px" : "auto";
        const playerHeight =
          uid === 1001 ? "360px" : uid === 1000 ? "576px" : "auto";

        // Check if player already exists
        if ($(`#player-wrapper-${uid}`).length === 0) {
          const player = $(`
            <div id="player-wrapper-${uid}">
              <p class="player-name">(${uid})</p>
              <div id="player-${uid}" class="player" style="width: ${playerWidth}; height: ${playerHeight};"></div>
            </div>
          `);
          $("#remote-playerlist").append(player);
        }
        user.videoTrack.play(`player-${uid}`);

        // Check if captured frame div already exists
        if ($(`#captured-frame-${uid}`).length === 0) {
          const capturedFrameDiv = $(`
            <div id="captured-frame-${uid}" style="width: ${playerWidth}; height: ${playerHeight}; display: ${
            DEBUG_MODE ? "block" : "none"
          };">
              <p>Captured Frames (${uid})</p>
              <img id="captured-image-${uid}" style="width: 100%; height: 100%; object-fit: contain;">
              <button id="download-frame-${uid}" class="btn btn-primary mt-2">Download Frame</button>
              <button id="download-base64-${uid}" class="btn btn-secondary mt-2 ml-2">Download Base64</button>
            </div>
          `);
          $("#captured-frames").append(capturedFrameDiv);
        }

        user.videoTrack.captureEnabled = true;
      }
      if (mediaType === "audio") {
        user.audioTrack.play();
      }

      resolve();
    } catch (error) {
      console.error(`subscribe error for ${uid} ${mediaType}:`, error);
      reject(error);
    }

    // Small delay between subscriptions to let WebRTC settle
    await new Promise(r => setTimeout(r, 100));
  }

  isProcessingSubscription = false;
}

/*
 * Add the local use to a remote channel.
 * Queues subscriptions to process them sequentially.
 *
 * @param  {IAgoraRTCRemoteUser} user - The {@link  https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/iagorartcremoteuser.html| remote user} to add.
 * @param {trackMediaType - The {@link https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/itrack.html#trackmediatype | media type} to add.
 */
async function subscribe(user, mediaType) {
  return new Promise((resolve, reject) => {
    subscriptionQueue.push({ user, mediaType, resolve, reject });
    processSubscriptionQueue();
  });
}

/*
 * Add a user who has subscribed to the live channel to the local interface.
 *
 * @param  {IAgoraRTCRemoteUser} user - The {@link  https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/iagorartcremoteuser.html| remote user} to add.
 * @param {trackMediaType - The {@link https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/itrack.html#trackmediatype | media type} to add.
 */
async function handleUserPublished(user, mediaType) {
  const id = user.uid;
  remoteUsers[id] = user;
  try {
    await subscribe(user, mediaType);
  } catch (error) {
    console.error(`Failed to subscribe to user ${id} ${mediaType}:`, error);
  }
}

/*
 * Remove the user specified from the channel in the local interface.
 *
 * @param  {string} user - The {@link  https://docs.agora.io/en/Voice/API%20Reference/web_ng/interfaces/iagorartcremoteuser.html| remote user} to remove.
 */
// ★ OKCREAL (Dec 19, 2026 — package 4B): black or missing camera frames → re-subscribe each published video track in
//   place (unsubscribe, then the same serialized subscribe the join uses). The server calls this before a full rejoin.
window.okcResubscribeVideo = async function () {
  const out = {};
  for (const id of Object.keys(remoteUsers)) {
    const user = remoteUsers[id];
    if (!user || !user.hasVideo) { out[id] = "no video published"; continue; }
    try {
      try { await client.unsubscribe(user, "video"); } catch (_) {}
      await subscribe(user, "video");
      out[id] = "resubscribed";
    } catch (e) {
      out[id] = "failed: " + String((e && e.message) || e).slice(0, 80);
    }
  }
  out.rtc_state = client && client.connectionState;
  return out;
};
window.okcRtcState = function () {
  return { state: client && client.connectionState, users: Object.keys(remoteUsers), video: Object.keys(remoteUsers).filter((k) => remoteUsers[k] && remoteUsers[k].videoTrack) };
};

function handleUserUnpublished(user, mediaType) {
  if (mediaType === "video") {
    const id = user.uid;
    delete remoteUsers[id];
    $(`#player-wrapper-${id}`).remove();
  }
}
function getCodec() {
  var radios = document.getElementsByName("radios");
  var value;
  for (var i = 0; i < radios.length; i++) {
    if (radios[i].checked) {
      value = radios[i].value;
    }
  }
  return value;
}

const captureSurfaces = new WeakMap();

// ★ OKCREAL (Sep 5, 2026 — Cap: "camera feed is glitchy, delayed too much for
//   navigation"). Upstream copied every frame at full resolution through
//   getCurrentFrameData → putImageData → toDataURL at q0.8: ~150–250 KB per
//   frame, 2–3 MB/s at 12 fps, and every hop after it (CDP, Python, Connect,
//   the phone) queued behind that. Now: draw straight from the playing <video>
//   (no pixel copy), scaled to maxWidth, so a feed frame is ~20–35 KB.
function _liveVideoEl(videoTrack) {
  try {
    const mst = videoTrack.getMediaStreamTrack && videoTrack.getMediaStreamTrack();
    for (const v of document.querySelectorAll("video")) {
      const so = v.srcObject;
      if (so && mst && so.getVideoTracks && so.getVideoTracks().includes(mst) && v.videoWidth > 0) return v;
    }
  } catch (e) {}
  return null;
}
async function captureFrameAsBase64(videoTrack, imageFormat, imageQuality, maxWidth) {
  let surface = captureSurfaces.get(videoTrack);
  if (!surface) {
    const canvas = document.createElement("canvas");
    surface = { canvas: canvas, context: canvas.getContext("2d", { alpha: false }) };
    captureSurfaces.set(videoTrack, surface);
  }
  const vid = _liveVideoEl(videoTrack);
  let sw, sh, source, frame = null;
  if (vid) { sw = vid.videoWidth; sh = vid.videoHeight; source = vid; }
  else {
    frame = await videoTrack.getCurrentFrameData();
    if (!frame) return null;
    sw = frame.width; sh = frame.height;
  }
  const scale = maxWidth && sw > maxWidth ? maxWidth / sw : 1;
  const w = Math.max(2, Math.round(sw * scale)), h = Math.max(2, Math.round(sh * scale));
  if (surface.canvas.width !== w) surface.canvas.width = w;
  if (surface.canvas.height !== h) surface.canvas.height = h;
  if (source) surface.context.drawImage(source, 0, 0, w, h);
  else if (scale === 1) surface.context.putImageData(frame, 0, 0);
  else {
    if (!surface.full) { surface.full = document.createElement("canvas"); surface.fullCtx = surface.full.getContext("2d"); }
    if (surface.full.width !== sw) surface.full.width = sw;
    if (surface.full.height !== sh) surface.full.height = sh;
    surface.fullCtx.putImageData(frame, 0, 0);
    surface.context.drawImage(surface.full, 0, 0, w, h);
  }
  const params = window.imageParams || { imageFormat: "jpeg", imageQuality: 0.8 };
  return surface.canvas.toDataURL(
    `image/${imageFormat || params.imageFormat}`,
    imageQuality === undefined
      ? params.imageQuality
      : imageQuality
  );
}

// Add at the beginning of the file
const DEBUG_MODE = false;
// Function to get the latest base64 frame for a specific UID
async function getLastBase64Frame(uid) {
  const packet = await getFramePacket(uid);
  return packet ? packet.data_url : null;
}

// Capture once and attach the capture time. The feed explicitly requests
// JPEG, while the v2 endpoints retain IMAGE_FORMAT compatibility.
async function getFramePacket(uid, imageFormat, imageQuality, maxWidth) {
  const user = remoteUsers[uid];
  if (!user || !user.videoTrack || !user.videoTrack.captureEnabled) {
    return null;
  }

  const capturedAt = Date.now() / 1000;
  try {
    const base64Frame = await captureFrameAsBase64(
      user.videoTrack,
      imageFormat,
      imageQuality,
      maxWidth
    );
    if (!base64Frame) return null;
    return { data_url: base64Frame, timestamp: capturedAt };
  } catch (err) {
    const text = String((err && err.message) || err);
    // getImageData with "source width is 0": the track is subscribed but
    // nothing decodes — the classic sign of a missing H.264 codec.
    if (/IndexSizeError|source (width|height) is 0/i.test(text)) {
      return {
        error:
          "video track is publishing but no frames are decoding (0x0); " +
          "the browser likely lacks the H.264 codec - install Google Chrome " +
          "or set CHROME_EXECUTABLE_PATH to a codec-capable browser",
      };
    }
    return { error: text };
  }
}

function initializeImageParams({ imageFormat, imageQuality }) {
  window.imageParams = { imageFormat, imageQuality };
}
window.initializeImageParams = initializeImageParams;
window.getLastBase64Frame = getLastBase64Frame;
window.getFramePacket = getFramePacket;

/*
 * Toggle mute/unmute for remote audio tracks (rover stream).
 * Does not affect browser-generated audio (e.g. TTS playback).
 */
var remoteAudioMuted = false;
function toggleRemoteAudio() {
  remoteAudioMuted = !remoteAudioMuted;
  Object.values(remoteUsers).forEach((user) => {
    if (user.audioTrack) {
      user.audioTrack.setVolume(remoteAudioMuted ? 0 : 100);
    }
  });
  var btn = document.getElementById("mute-remote");
  if (btn) {
    btn.textContent = remoteAudioMuted
      ? "Unmute Remote Audio"
      : "Mute Remote Audio";
    btn.classList.toggle("btn-secondary", !remoteAudioMuted);
    btn.classList.toggle("btn-danger", remoteAudioMuted);
  }
}
window.toggleRemoteAudio = toggleRemoteAudio;

/*
 * Play an audio file through the Agora RTC channel so it reaches the rover's speaker.
 * @param {string} audioUrl - URL to the audio file (served from /static/)
 */
// ★ OKCREAL (Sep 5, 2026): calls are chained so two utterances can never publish
//   two audio tracks at once; the fetch bypasses the page cache so a fresh clip is
//   never replaced by a previously played one at the same URL.
let _speakChain = Promise.resolve();
function playAudioToRover(audioUrl) {
  const run = () => _playAudioToRoverNow(audioUrl);
  const p = _speakChain.then(run, run);
  _speakChain = p.catch(() => {});
  return p;
}
async function _playAudioToRoverNow(audioUrl) {
  const response = await fetch(audioUrl, { cache: "no-store" });
  if (!response.ok) throw new Error("tts fetch " + response.status);
  const arrayBuffer = await response.arrayBuffer();
  const audioContext = new AudioContext({ sampleRate: 48000 });

  if (audioContext.state === "suspended") {
    await audioContext.resume();
  }

  const audioBuffer = await audioContext.decodeAudioData(arrayBuffer);

  // Pad silence before and after the speech so the Agora stream has time to
  // establish before real audio arrives, and the pipeline fully drains before
  // we unpublish. More reliable than fixed setTimeout delays.
  const sampleRate = audioContext.sampleRate;
  const leadSamples = Math.floor(sampleRate * 1.0);  // 1s: rover needs time to subscribe after publish
  const tailSamples = Math.floor(sampleRate * 1.0);  // 1s: drain Agora pipeline before unpublish
  const channels = audioBuffer.numberOfChannels;
  const paddedBuffer = audioContext.createBuffer(
    channels,
    leadSamples + audioBuffer.length + tailSamples,
    sampleRate
  );
  for (let c = 0; c < channels; c++) {
    paddedBuffer.getChannelData(c).set(audioBuffer.getChannelData(c), leadSamples);
  }

  const destination = audioContext.createMediaStreamDestination();
  const source = audioContext.createBufferSource();
  source.buffer = paddedBuffer;
  source.connect(destination);

  const audioTrack = AgoraRTC.createCustomAudioTrack({
    mediaStreamTrack: destination.stream.getAudioTracks()[0],
  });

  await client.publish(audioTrack);
  source.start(0);

  return new Promise((resolve, reject) => {
    source.onended = async () => {
      try {
        await client.unpublish(audioTrack);
        audioTrack.close();
        await audioContext.close();
        resolve("done");
      } catch (err) {
        reject(err);
      }
    };
  });
}
window.playAudioToRover = playAudioToRover;

// ★ OKCREAL (Sep 5, 2026 — Cap: "activate the rover's microphone so I can hear
//   the environment"). The rover already publishes its mic into the Agora
//   channel (this page plays it, silently, in the headless browser). This tap
//   pulls that remote audio track, downsamples 48 kHz → 16 kHz PCM16 mono, and
//   pushes it to the SDK server over a local WebSocket (/ws/audio-ingest, same
//   ingest token the telemetry push uses) so GET /audio-feed can stream it out.
let _audioTap = null, _audioTapWant = false, _audioTapRetry = null;
function _roverAudioTrack() {
  for (const u of Object.values(remoteUsers || {})) if (u && u.audioTrack) return u.audioTrack;
  return null;
}
async function _audioTapStart() {
  if (_audioTap) return "on";
  const track = _roverAudioTrack();
  if (!track) throw new Error("rover audio track not subscribed yet");
  const mst = track.getMediaStreamTrack();
  const tokEl = document.getElementById("ingest_token");
  const tok = tokEl ? tokEl.value : "";
  const ctx = new AudioContext({ sampleRate: 48000 });
  if (ctx.state === "suspended") await ctx.resume();
  const src = ctx.createMediaStreamSource(new MediaStream([mst]));
  const proc = ctx.createScriptProcessor(4096, 1, 1);
  const sink = ctx.createGain(); sink.gain.value = 0;
  const ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws/audio-ingest?token=" + encodeURIComponent(tok));
  ws.binaryType = "arraybuffer";
  proc.onaudioprocess = (e) => {
    if (ws.readyState !== WebSocket.OPEN || ws.bufferedAmount > 256 * 1024) return;
    const f = e.inputBuffer.getChannelData(0);
    const n = Math.floor(f.length / 3);
    const out = new Int16Array(n);
    for (let i = 0; i < n; i++) {
      const v = (f[3 * i] + f[3 * i + 1] + f[3 * i + 2]) / 3;
      out[i] = Math.max(-1, Math.min(1, v)) * 32767;
    }
    ws.send(out.buffer);
  };
  src.connect(proc); proc.connect(sink); sink.connect(ctx.destination);
  _audioTap = { ctx, src, proc, sink, ws };
  ws.onclose = () => { if (_audioTap && _audioTap.ws === ws) { _audioTapTeardown(); if (_audioTapWant) _audioTapSchedule(); } };
  return "on";
}
function _audioTapTeardown() {
  const t = _audioTap; _audioTap = null;
  if (!t) return;
  try { t.proc.onaudioprocess = null; t.src.disconnect(); t.proc.disconnect(); t.sink.disconnect(); } catch (e) {}
  try { if (t.ws.readyState <= 1) t.ws.close(); } catch (e) {}
  try { t.ctx.close(); } catch (e) {}
}
function _audioTapSchedule() {
  if (_audioTapRetry) return;
  _audioTapRetry = setTimeout(async () => {
    _audioTapRetry = null;
    if (!_audioTapWant || _audioTap) return;
    try { await _audioTapStart(); } catch (e) { _audioTapSchedule(); }
  }, 2000);
}
async function setAudioTap(on) {
  _audioTapWant = !!on;
  if (!on) { if (_audioTapRetry) { clearTimeout(_audioTapRetry); _audioTapRetry = null; } _audioTapTeardown(); return "off"; }
  try { return await _audioTapStart(); }
  catch (e) { _audioTapSchedule(); return "waiting: " + e.message; }
}
function audioTapStatus() { return { want: _audioTapWant, on: !!_audioTap, track: !!_roverAudioTrack() }; }
window.setAudioTap = setAudioTap;

// ★ OKCREAL (Sep 5, 2026 — Cap: "the original Frodobots dashboard let you talk
//   through your browser in your voice through the robot"). Live TALK relay:
//   the console streams 16 kHz PCM chunks → SDK /talk → this page, which plays
//   them into a custom Agora audio track published under the DRIVER credential
//   (the spectator token a console joins with may not carry publish rights).
//   Track is published on the first chunk and dropped after 2 s of silence.
let _talk = null, _talkIdleT = null;
async function _talkStart() {
  if (_talk) return _talk;
  const ctx = new AudioContext({ sampleRate: 48000 });
  if (ctx.state === "suspended") await ctx.resume();
  const dest = ctx.createMediaStreamDestination();
  const track = AgoraRTC.createCustomAudioTrack({ mediaStreamTrack: dest.stream.getAudioTracks()[0] });
  await client.publish(track);
  _talk = { ctx, dest, track, nextT: 0, chunks: 0 };
  return _talk;
}
async function _talkStop() {
  const t = _talk; _talk = null;
  if (!t) return "idle";
  try { await client.unpublish(t.track); t.track.close(); } catch (e) {}
  try { await t.ctx.close(); } catch (e) {}
  return "stopped";
}
async function talkFeed(b64, rate) {
  const t = await _talkStart();
  const bin = atob(b64); const n = bin.length >> 1; const pcm = new Int16Array(n);
  for (let i = 0; i < n; i++) pcm[i] = (bin.charCodeAt(2 * i) | (bin.charCodeAt(2 * i + 1) << 8)) << 16 >> 16;
  const sr = rate || 16000;
  const buf = t.ctx.createBuffer(1, n, sr); const ch = buf.getChannelData(0);
  for (let i = 0; i < n; i++) ch[i] = pcm[i] / 32768;
  const src = t.ctx.createBufferSource(); src.buffer = buf; src.connect(t.dest);
  const now = t.ctx.currentTime; if (t.nextT < now + 0.05) t.nextT = now + 0.25;
  src.start(t.nextT); t.nextT += n / sr; t.chunks++;
  if (_talkIdleT) clearTimeout(_talkIdleT);
  _talkIdleT = setTimeout(() => { _talkStop(); }, 2000);
  return t.chunks;
}
window.talkFeed = talkFeed;
window.talkStop = _talkStop;
window.talkStatus = () => ({ live: !!_talk, chunks: _talk ? _talk.chunks : 0 });
window.audioTapStatus = audioTapStatus;

// ★ OKCREAL (Sep 4, 2026): play a LIVE audio stream (e.g. an internet radio
//   station) through the rover speaker until stopped. playAudioToRover fetches
//   a whole file and decodes it, so it cannot take an endless stream; this
//   uses an <audio> element as the source and keeps the custom track
//   published until window.stopLiveAudioToRover() is called.
let _liveAudio = null;
async function playLiveAudioToRover(streamUrl) {
  await stopLiveAudioToRover();
  const el = document.createElement("audio");
  el.crossOrigin = "anonymous";
  el.src = streamUrl;
  el.preload = "none";
  const audioContext = new AudioContext({ sampleRate: 48000 });
  if (audioContext.state === "suspended") await audioContext.resume();
  const source = audioContext.createMediaElementSource(el);
  const destination = audioContext.createMediaStreamDestination();
  source.connect(destination);
  const audioTrack = AgoraRTC.createCustomAudioTrack({ mediaStreamTrack: destination.stream.getAudioTracks()[0] });
  await client.publish(audioTrack);
  await el.play();
  _liveAudio = { el, audioContext, audioTrack };
  return "playing";
}
async function stopLiveAudioToRover() {
  if (!_liveAudio) return "idle";
  const { el, audioContext, audioTrack } = _liveAudio; _liveAudio = null;
  try { el.pause(); el.src = ""; } catch (e) {}
  try { await client.unpublish(audioTrack); audioTrack.close(); } catch (e) {}
  try { await audioContext.close(); } catch (e) {}
  return "stopped";
}
function liveAudioStatus() { return _liveAudio ? { playing: !_liveAudio.el.paused, src: _liveAudio.el.currentSrc } : { playing: false }; }
window.playLiveAudioToRover = playLiveAudioToRover;
window.stopLiveAudioToRover = stopLiveAudioToRover;
window.liveAudioStatus = liveAudioStatus;
