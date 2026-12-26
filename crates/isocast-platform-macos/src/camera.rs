//! Camera capture with AVFoundation: built-in and USB cameras, capture
//! cards, Continuity Camera, and iPhone or iPad screens over USB.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::ptr::NonNull;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;
use std::time::{Duration, Instant};

/// How long an iPhone or iPad screen may take to send its first frame.
const SCREEN_FIRST_FRAME: Duration = Duration::from_secs(5);
/// How long a started session may take to have a clock.
const SESSION_CLOCK: Duration = Duration::from_millis(500);

use anyhow::{Context, Result, anyhow, bail};
use block2::RcBlock;
use dispatch2::{DispatchQueue, DispatchRetained};
use isocast_engine::{CameraRequest, CaptureFormat, Time, VideoSink};
use isocast_protocol::Canvas;
use objc2::rc::{Retained, autoreleasepool};
use objc2::runtime::{AnyObject, ProtocolObject};
use objc2::{AllocAnyThread, DefinedClass, define_class, msg_send};
use objc2_av_foundation::{
    AVCaptureConnection, AVCaptureDevice, AVCaptureDeviceFormat, AVCaptureDeviceInput,
    AVCaptureDeviceWasDisconnectedNotification, AVCaptureOutput, AVCaptureSession,
    AVCaptureSessionErrorKey, AVCaptureSessionRuntimeErrorNotification, AVCaptureVideoDataOutput,
    AVCaptureVideoDataOutputSampleBufferDelegate,
};
use objc2_core_foundation::CFType;
use objc2_core_media::{
    CMClock, CMSampleBuffer, CMSyncConvertTime, CMTime, CMVideoFormatDescriptionGetDimensions,
};
use objc2_core_video::{
    CVPixelBufferGetHeight, CVPixelBufferGetWidth, kCVPixelBufferPixelFormatTypeKey,
    kCVPixelFormatType_420YpCbCr8BiPlanarFullRange,
    kCVPixelFormatType_420YpCbCr8BiPlanarVideoRange,
};
use objc2_foundation::{
    NSDictionary, NSError, NSNotification, NSNotificationCenter, NSNumber, NSObject,
    NSObjectProtocol, NSString,
};

use crate::devices::{allow_device_screens, find_camera, is_device_screen};
use crate::writer::catch;
use crate::{PixelBuffer, try_from_cm_time};

/// A running camera capture. Dropping it stops the session.
pub struct CameraCapture {
    session: Retained<AVCaptureSession>,
    output: Retained<AVCaptureVideoDataOutput>,
    observers: Vec<Retained<ProtocolObject<dyn NSObjectProtocol>>>,
    // Kept alive for the output, which holds them weakly.
    delegate: Retained<VideoDelegate>,
    _queue: DispatchRetained<DispatchQueue>,
}

// SAFETY: AVCaptureSession may be stopped from any thread; the delegate is
// only called by AVFoundation on its queue.
unsafe impl Send for CameraCapture {}

impl Drop for CameraCapture {
    fn drop(&mut self) {
        autoreleasepool(|_| {
            unwatch(&self.observers);
            unsafe {
                self.output.setSampleBufferDelegate_queue(None, None);
                self.session.stopRunning();
            }
        });
    }
}

/// Start capturing the camera `query` names.
pub fn capture_camera(
    query: &str,
    request: CameraRequest,
    canvas: &Canvas,
    sink: VideoSink<PixelBuffer>,
) -> Result<(CameraCapture, CaptureFormat)> {
    autoreleasepool(|_| capture_camera_inner(query, request, canvas, sink))
}

fn capture_camera_inner(
    query: &str,
    request: CameraRequest,
    canvas: &Canvas,
    sink: VideoSink<PixelBuffer>,
) -> Result<(CameraCapture, CaptureFormat)> {
    // On macOS, AVCaptureSession::startRunning() can succeed with 0 frames
    // when camera authorization is still NotDetermined; refuse to report the
    // camera as running until macOS has actually granted access.
    if let Ok(perms) = crate::devices::permissions()
        && !matches!(
            perms.camera,
            isocast_protocol::devices::Permission::Granted
                | isocast_protocol::devices::Permission::Unknown
        )
    {
        bail!(
            "camera permission is {} (run `isocast permissions --request camera` or allow Camera \
             access in System Settings → Privacy & Security → Camera)",
            perms.camera.label()
        );
    }
    allow_device_screens();
    let device = find_camera(query)?;
    let name = unsafe { device.localizedName() }.to_string();
    // An iPhone or iPad screen has no fixed formats; its size is whatever
    // its first frame is.
    let screen = is_device_screen(&device);
    let choice = if screen {
        None
    } else {
        Some(choose_format(&device, request, canvas).with_context(|| format!("camera {name:?}"))?)
    };

    let input =
        unsafe { AVCaptureDeviceInput::deviceInputWithDevice_error(&device) }.map_err(|err| {
            anyhow!(
                "could not open {name:?}: {} (camera permission: System Settings → Privacy & \
                 Security → Camera)",
                err.localizedDescription()
            )
        })?;
    let session = unsafe { AVCaptureSession::new() };
    let output = unsafe { AVCaptureVideoDataOutput::new() };
    // 4:2:0 video range is what the encoder wants; devices that deliver
    // something else (4:2:2 capture cards, BGRA virtual cameras) are
    // converted on the way, which also hands us buffers from the capture
    // output's own pool: passing a virtual camera's BGRA buffers through
    // held them past its small pool (Studio NDI allows 5) and it stalled.
    let format = NSNumber::new_u32(kCVPixelFormatType_420YpCbCr8BiPlanarVideoRange);
    // SAFETY: CFString is toll-free bridged with NSString.
    let key: &NSString =
        unsafe { &*(kCVPixelBufferPixelFormatTypeKey as *const _ as *const NSString) };
    let settings = NSDictionary::<NSString, AnyObject>::from_slices(&[key], &[&*format]);
    let delegate = VideoDelegate::new(sink, name.to_string());
    let queue = crate::interactive_queue("isocast.camera-capture");
    unsafe {
        output.setVideoSettings(Some(&settings));
        output.setAlwaysDiscardsLateVideoFrames(true);
        output.setSampleBufferDelegate_queue(
            Some(ProtocolObject::from_ref(&*delegate)),
            Some(&queue),
        );
    }

    let mut began = false;
    let added = catch(|| unsafe {
        session.beginConfiguration();
        began = true;
        let added = session.canAddInput(&input) && session.canAddOutput(&output);
        if added {
            session.addInput(&input);
            session.addOutput(&output);
        }
        added
    });
    match added {
        Ok(true) => {}
        Ok(false) => {
            if began {
                let _ = catch(|| unsafe { session.commitConfiguration() });
            }
            bail!("{name:?} can't be added to a capture session");
        }
        Err(err) => {
            if began {
                let _ = catch(|| unsafe { session.commitConfiguration() });
            }
            return Err(err);
        }
    }
    let configured = unsafe { device.lockForConfiguration() }.map_err(|err| {
        anyhow!(
            "could not configure {name:?}: {}",
            err.localizedDescription()
        )
    });
    if configured.is_ok()
        && let Some(choice) = &choice
    {
        apply_format_and_rate(&device, &name, choice);
    }
    // Commit before unlocking so the session keeps the device's active format
    // and frame duration instead of reverting to its preset.
    unsafe { session.commitConfiguration() };
    if configured.is_ok() {
        unsafe { device.unlockForConfiguration() };
    }
    configured?;

    let observers = watch(&session, &device, {
        let delegate = delegate.clone();
        move |reason| (delegate.ivars().sink.stopped)(reason)
    });
    // Own the session and observers immediately so any early error removes
    // observers, clears the delegate, and stops the session via `Drop`.
    let capture = CameraCapture {
        session,
        output,
        observers,
        delegate,
        _queue: queue,
    };
    unsafe { capture.session.startRunning() };
    if !unsafe { capture.session.isRunning() } {
        bail!("{name:?} did not start");
    }
    *capture
        .delegate
        .ivars()
        .clock
        .lock()
        .unwrap_or_else(|e| e.into_inner()) = session_clock(&capture.session, &name);
    let format = match choice {
        Some(choice) => {
            // macOS AVCaptureSession::startRunning() can reset both a UVC
            // device's activeFormat and activeVideoMin/MaxFrameDuration back to
            // its default (e.g. 1920×1080 @ 25 fps on Elgato 4K S, even when
            // 3840×2160 @ 60 fps was set inside begin/commitConfiguration).
            if reapply_format_if_reset(&device, &name, &choice) {
                *capture
                    .delegate
                    .ivars()
                    .clock
                    .lock()
                    .unwrap_or_else(|e| e.into_inner()) = session_clock(&capture.session, &name);
            }
            let format = read_active_format(&device, &name, &choice);
            capture
                .delegate
                .ivars()
                .ready
                .store(true, Ordering::Release);
            format
        }
        None => {
            // Enable delivery right after storing the clock so a static iOS
            // USB screen's first frame is not discarded while waiting for it.
            capture
                .delegate
                .ivars()
                .ready
                .store(true, Ordering::Release);
            let deadline = Instant::now() + SCREEN_FIRST_FRAME;
            let size = loop {
                if let Some(size) = *capture
                    .delegate
                    .ivars()
                    .first_size
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                {
                    break size;
                }
                if Instant::now() > deadline {
                    bail!(
                        "{name:?} sent no picture; unlock the device, keep its screen on, and \
                         check that it trusts this Mac"
                    );
                }
                thread::sleep(Duration::from_millis(20));
            };
            CaptureFormat {
                width: size.0,
                height: size.1,
                fps: canvas.fps,
            }
        }
    };
    Ok((capture, format))
}

/// Report a session runtime error or the device disconnecting to
/// `stopped`. The returned observers must be passed to [`unwatch`].
pub(crate) fn watch(
    session: &AVCaptureSession,
    device: &AVCaptureDevice,
    stopped: impl Fn(String) + Clone + 'static,
) -> Vec<Retained<ProtocolObject<dyn NSObjectProtocol>>> {
    let center = NSNotificationCenter::defaultCenter();
    let on_error = RcBlock::new({
        let stopped = stopped.clone();
        move |note: NonNull<NSNotification>| {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                autoreleasepool(|_| {
                    let note = unsafe { note.as_ref() };
                    let reason = note
                        .userInfo()
                        .and_then(|info| info.objectForKey(unsafe { AVCaptureSessionErrorKey }))
                        .and_then(|err| err.downcast::<NSError>().ok())
                        .map(|err| err.localizedDescription().to_string())
                        .unwrap_or_else(|| "the capture session failed".into());
                    stopped(reason);
                });
            }));
        }
    });
    let on_disconnect = RcBlock::new(move |_note: NonNull<NSNotification>| {
        let _ = catch_unwind(AssertUnwindSafe(|| {
            stopped("the device was disconnected".into());
        }));
    });
    unsafe {
        vec![
            center.addObserverForName_object_queue_usingBlock(
                Some(AVCaptureSessionRuntimeErrorNotification),
                Some(session),
                None,
                &on_error,
            ),
            center.addObserverForName_object_queue_usingBlock(
                Some(AVCaptureDeviceWasDisconnectedNotification),
                Some(device),
                None,
                &on_disconnect,
            ),
        ]
    }
}

pub(crate) fn unwatch(observers: &[Retained<ProtocolObject<dyn NSObjectProtocol>>]) {
    let center = NSNotificationCenter::defaultCenter();
    for observer in observers {
        let observer: &AnyObject = observer.as_ref();
        unsafe { center.removeObserver(observer) };
    }
}

/// The clock a running session's sample times are on. A session has none
/// before it starts: read then, a microphone's times pass for host time and
/// run away from it with the device's crystal (0.1 s an hour at 26 ppm).
pub(crate) fn session_clock(session: &AVCaptureSession, name: &str) -> Option<Retained<CMClock>> {
    let deadline = Instant::now() + SESSION_CLOCK;
    loop {
        if let Some(clock) = unsafe { session.synchronizationClock() } {
            return Some(clock);
        }
        if Instant::now() > deadline {
            isocast_diagnostics::diagnostic!(
                "warn";
                "{name:?}: its capture session has no clock; its sound and picture may drift apart"
            );
            return None;
        }
        thread::sleep(Duration::from_millis(10));
    }
}

/// A sample time on `clock` (a capture session's clock) as host time. They
/// are usually the same clock. Returns `None` when the timestamp is invalid,
/// non-finite, or cannot be converted (for example, after a clock loses sync).
pub(crate) fn host_time(time: CMTime, clock: Option<&CMClock>) -> Option<Time> {
    let direct = try_from_cm_time(time)?;
    let Some(clock) = clock else {
        return Some(direct);
    };
    let host = unsafe { CMClock::host_time_clock() };
    let (from, to): (&CFType, &CFType) = (clock.as_ref(), host.as_ref());
    if from == to {
        return Some(direct);
    }
    try_from_cm_time(unsafe { CMSyncConvertTime(time, from, to) })
}

pub(crate) struct FormatChoice {
    format: Retained<AVCaptureDeviceFormat>,
    pub width: u32,
    pub height: u32,
    frame_duration: CMTime,
    pub fps: u32,
}

/// The format to capture in. Without a request: the highest frame rate up
/// to the canvas rate (a 1080p60 facecam beats 4K30, 1080p60 beats 720p120),
/// then the largest size that fits on the canvas either way round (else the
/// smallest larger one: no 4:3 1920×1440 on a 1080p canvas when 1920×1080
/// is there; 1920×1080 on a 1080×1920 one), turned as the canvas is if it
/// can be, then a 4:2:0 pixel format, which needs no conversion.
pub(crate) fn choose_format(
    device: &AVCaptureDevice,
    request: CameraRequest,
    canvas: &Canvas,
) -> Result<FormatChoice> {
    let canvas_fps = canvas.fps;
    let target = request.fps.unwrap_or(canvas_fps) as f64;
    // Frame rate, fits, size, turned as the canvas, pixel format.
    type Score = (u32, bool, u64, bool, u8);
    let mut best: Option<(Score, FormatChoice)> = None;
    let mut offered = Vec::new();
    for format in unsafe { device.formats() }.iter() {
        let description = unsafe { format.formatDescription() };
        let size = unsafe { CMVideoFormatDescriptionGetDimensions(&description) };
        let (width, height) = (size.width as u32, size.height as u32);
        let pixel_format = unsafe { description.media_sub_type() };
        let pixel_score = if pixel_format == kCVPixelFormatType_420YpCbCr8BiPlanarVideoRange {
            2
        } else if pixel_format == kCVPixelFormatType_420YpCbCr8BiPlanarFullRange {
            1
        } else {
            0
        };
        for range in unsafe { format.videoSupportedFrameRateRanges() }.iter() {
            let (min, max) = unsafe { (range.minFrameRate(), range.maxFrameRate()) };
            offered.push(format!(
                "{width}×{height} @ {}",
                (max * 100.0).round() / 100.0
            ));
            if request.size.is_some_and(|wanted| wanted != (width, height)) {
                continue;
            }
            // Run at the target rate if the range allows it, else as close
            // as the range gets. Clamp to the range's exact CMTime endpoints so
            // discrete UVC intervals (e.g. 1000000/60000240 for 166666 * 100 ns)
            // are not rejected by AVFoundation for differing by nanoseconds.
            let (min_dur, max_dur) =
                unsafe { (range.minFrameDuration(), range.maxFrameDuration()) };
            let (rate, frame_duration) = if (min - 0.01..=max + 0.01).contains(&target) {
                let duration =
                    clamp_frame_duration(target.round().max(1.0) as u32, min_dur, max_dur);
                (rate_from_duration(duration).unwrap_or(target), duration)
            } else if max < target {
                (max, min_dur)
            } else {
                (min, max_dur)
            };
            if request.fps.is_some() && (rate - target).abs() > 0.5 {
                continue;
            }
            let fps = rate.round() as u32;
            let area = width as u64 * height as u64;
            let fits = width.max(height) <= canvas.width.max(canvas.height)
                && width.min(height) <= canvas.width.min(canvas.height);
            let score = (
                fps.min(canvas_fps),
                fits,
                if fits { area } else { u64::MAX - area },
                (width >= height) == (canvas.width >= canvas.height),
                pixel_score,
            );
            if best.as_ref().is_none_or(|(b, _)| score > *b) {
                best = Some((
                    score,
                    FormatChoice {
                        format: format.clone(),
                        width,
                        height,
                        frame_duration,
                        fps,
                    },
                ));
            }
        }
    }
    offered.dedup();
    best.map(|(_, choice)| choice).ok_or_else(|| {
        anyhow!(
            "no format matches {}; the device offers: {}",
            describe(request),
            offered.join(", ")
        )
    })
}

fn rate_from_duration(duration: CMTime) -> Option<f64> {
    let seconds = unsafe { duration.seconds() };
    (seconds.is_finite() && seconds > 0.0).then_some(1.0 / seconds)
}

fn fps_from_duration(duration: CMTime) -> Option<u32> {
    rate_from_duration(duration).map(|rate| rate.round().max(1.0) as u32)
}

/// Clamp `1 / target_fps` into `[min_dur, max_dur]` using exact rational
/// `CMTime` comparison, preserving the device's own endpoint value and
/// timescale on fixed-rate ranges.
fn clamp_frame_duration(target_fps: u32, min_dur: CMTime, max_dur: CMTime) -> CMTime {
    let (lo, hi) = if unsafe { min_dur.compare(max_dur) } <= 0 {
        (min_dur, max_dur)
    } else {
        (max_dur, min_dur)
    };
    if unsafe { lo.compare(hi) } == 0 {
        return lo;
    }
    let desired = unsafe { CMTime::new(1, target_fps.max(1) as i32) };
    if unsafe { desired.compare(lo) } <= 0 {
        lo
    } else if unsafe { desired.compare(hi) } >= 0 {
        hi
    } else {
        desired
    }
}

fn apply_format_and_rate(device: &AVCaptureDevice, name: &str, choice: &FormatChoice) {
    if let Err(err) = catch(|| unsafe { device.setActiveFormat(&choice.format) }) {
        isocast_diagnostics::diagnostic!(
            "warn";
            "camera {name:?}: failed to set active format {}×{}: {err:#}",
            choice.width,
            choice.height
        );
    }
    apply_frame_duration(device, name, choice);
}

fn reapply_format_if_reset(device: &AVCaptureDevice, name: &str, choice: &FormatChoice) -> bool {
    let active = unsafe { device.activeFormat() };
    let format_drifted = !active.isEqual(Some(choice.format.as_ref()));
    let cur_min = unsafe { device.activeVideoMinFrameDuration() };
    let cur_max = unsafe { device.activeVideoMaxFrameDuration() };
    let rate_drifted = unsafe {
        cur_min.compare(choice.frame_duration) != 0 || cur_max.compare(choice.frame_duration) != 0
    };
    if !format_drifted && !rate_drifted {
        return false;
    }
    match unsafe { device.lockForConfiguration() } {
        Ok(()) => {
            if format_drifted {
                apply_format_and_rate(device, name, choice);
            } else {
                apply_frame_duration(device, name, choice);
            }
            unsafe { device.unlockForConfiguration() };
            true
        }
        Err(err) => {
            isocast_diagnostics::diagnostic!(
                "warn";
                "camera {name:?}: could not re-lock after startRunning to restore {}×{} @ {} fps: {}",
                choice.width,
                choice.height,
                choice.fps,
                err.localizedDescription()
            );
            false
        }
    }
}

fn apply_frame_duration(device: &AVCaptureDevice, name: &str, choice: &FormatChoice) {
    let dur = choice.frame_duration;
    let (value, timescale) = (dur.value, dur.timescale);
    let current_max = unsafe { device.activeVideoMaxFrameDuration() };
    let raising =
        rate_from_duration(current_max).is_some() && unsafe { dur.compare(current_max) } > 0;
    let set_min = || {
        if let Err(err) = catch(|| unsafe { device.setActiveVideoMinFrameDuration(dur) }) {
            isocast_diagnostics::diagnostic!(
                "warn";
                "camera {name:?}: rejected min frame duration {value}/{timescale} ({} fps): {err:#}",
                choice.fps
            );
        }
    };
    let set_max = || {
        if let Err(err) = catch(|| unsafe { device.setActiveVideoMaxFrameDuration(dur) }) {
            isocast_diagnostics::diagnostic!(
                "warn";
                "camera {name:?}: rejected max frame duration {value}/{timescale} ({} fps): {err:#}",
                choice.fps
            );
        }
    };
    if raising {
        set_max();
        set_min();
    } else {
        set_min();
        set_max();
    }
}

fn read_active_format(
    device: &AVCaptureDevice,
    name: &str,
    fallback: &FormatChoice,
) -> CaptureFormat {
    let active = unsafe { device.activeFormat() };
    let description = unsafe { active.formatDescription() };
    let dim = unsafe { CMVideoFormatDescriptionGetDimensions(&description) };
    let (width, height) = if dim.width > 0 && dim.height > 0 {
        (dim.width as u32, dim.height as u32)
    } else {
        (fallback.width, fallback.height)
    };
    let active_min = unsafe { device.activeVideoMinFrameDuration() };
    let fps = fps_from_duration(active_min).unwrap_or(fallback.fps);
    if fps != fallback.fps || (width, height) != (fallback.width, fallback.height) {
        isocast_diagnostics::diagnostic!(
            "warn";
            "camera {name:?}: requested {}×{} @ {} fps, running at {width}×{height} @ {fps} fps",
            fallback.width,
            fallback.height,
            fallback.fps
        );
    }
    CaptureFormat { width, height, fps }
}

fn describe(request: CameraRequest) -> String {
    match (request.size, request.fps) {
        (Some((w, h)), Some(fps)) => format!("{w}×{h} @ {fps}"),
        (Some((w, h)), None) => format!("{w}×{h}"),
        (None, Some(fps)) => format!("{fps} fps"),
        (None, None) => "any format".into(),
    }
}

pub struct DelegateIvars {
    frames: Mutex<Option<crate::FramePool>>,
    /// The size of the first frame, for devices without fixed formats.
    first_size: Mutex<Option<(u32, u32)>>,
    /// The device's name, and frames the capture output discarded since
    /// the last report (logged at most every 5 s, so a camera losing frames
    /// shows in isocastd's log).
    name: String,
    dropped: Mutex<(Instant, u64)>,
    /// With ISOCAST_CAMERA_STATS set: frames delivered since the last
    /// report, logged every 5 s (to measure a camera's real rate).
    delivered: Option<Mutex<(Instant, u64)>>,
    sink: VideoSink<PixelBuffer>,
    /// The session's clock, which sample times are on.
    clock: Mutex<Option<Retained<CMClock>>>,
    /// Set once `clock` is stored (and any reset format is reapplied).
    ready: AtomicBool,
    /// Rate-limited count of skipped frames with invalid timestamps.
    invalid_pts: Mutex<(Option<Instant>, u64)>,
}

define_class!(
    // SAFETY: NSObject has no subclassing requirements, and VideoDelegate
    // doesn't implement Drop.
    #[unsafe(super(NSObject))]
    #[name = "IsocastCameraOutput"]
    #[ivars = DelegateIvars]
    pub struct VideoDelegate;

    unsafe impl NSObjectProtocol for VideoDelegate {}

    unsafe impl AVCaptureVideoDataOutputSampleBufferDelegate for VideoDelegate {
        #[unsafe(method(captureOutput:didOutputSampleBuffer:fromConnection:))]
        fn did_output(
            &self,
            _output: &AVCaptureOutput,
            sample: &CMSampleBuffer,
            _connection: &AVCaptureConnection,
        ) {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                autoreleasepool(|_| self.handle_output(sample));
            }));
        }

        #[unsafe(method(captureOutput:didDropSampleBuffer:fromConnection:))]
        fn did_drop(
            &self,
            _output: &AVCaptureOutput,
            _sample: &CMSampleBuffer,
            _connection: &AVCaptureConnection,
        ) {
            let _ = catch_unwind(AssertUnwindSafe(|| {
                autoreleasepool(|_| {
                    let mut dropped = self
                        .ivars()
                        .dropped
                        .lock()
                        .unwrap_or_else(|e| e.into_inner());
                    dropped.1 += 1;
                    if dropped.0.elapsed() >= Duration::from_secs(5) {
                        isocast_diagnostics::output::deferred(
                            "warn",
                            module_path!(),
                            format!(
                                "isocastd: camera {:?}: the capture output discarded {} late frame(s) in {:.0} s",
                                self.ivars().name,
                                dropped.1,
                                dropped.0.elapsed().as_secs_f64()
                            ),
                        );
                        *dropped = (Instant::now(), 0);
                    }
                });
            }));
        }
    }
);

impl VideoDelegate {
    fn new(sink: VideoSink<PixelBuffer>, name: String) -> Retained<Self> {
        let this = Self::alloc().set_ivars(DelegateIvars {
            frames: Mutex::new(None),
            first_size: Mutex::new(None),
            name,
            dropped: Mutex::new((Instant::now(), 0)),
            delivered: std::env::var_os("ISOCAST_CAMERA_STATS")
                .map(|_| Mutex::new((Instant::now(), 0))),
            sink,
            clock: Mutex::new(None),
            ready: AtomicBool::new(false),
            invalid_pts: Mutex::new((None, 0)),
        });
        unsafe { msg_send![super(this), init] }
    }

    fn handle_output(&self, sample: &CMSampleBuffer) {
        let ivars = self.ivars();
        if !ivars.ready.load(Ordering::Acquire) {
            return;
        }
        let Some(image) = (unsafe { sample.image_buffer() }) else {
            return;
        };
        let time = unsafe { sample.presentation_time_stamp() };
        // Release the clock lock before converting timestamps or copying.
        let clock = ivars
            .clock
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let Some(pts) = host_time(time, clock.as_deref()) else {
            let mut invalid = ivars.invalid_pts.lock().unwrap_or_else(|e| e.into_inner());
            invalid.1 += 1;
            if invalid
                .0
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(5))
            {
                isocast_diagnostics::output::deferred(
                    "warn",
                    module_path!(),
                    format!(
                        "isocastd: camera {:?}: skipped {} frame(s) with invalid timestamps",
                        ivars.name, invalid.1
                    ),
                );
                *invalid = (Some(Instant::now()), 0);
            }
            return;
        };
        {
            let mut first = ivars.first_size.lock().unwrap_or_else(|e| e.into_inner());
            if first.is_none() {
                *first = Some((
                    CVPixelBufferGetWidth(&image) as u32,
                    CVPixelBufferGetHeight(&image) as u32,
                ));
            }
        }
        if let Some(delivered) = &ivars.delivered {
            let mut delivered = delivered.lock().unwrap_or_else(|e| e.into_inner());
            delivered.1 += 1;
            let seconds = delivered.0.elapsed().as_secs_f64();
            if seconds >= 5.0 {
                isocast_diagnostics::output::deferred(
                    "info",
                    module_path!(),
                    format!(
                        "isocastd: camera {:?}: {:.1} frames/s delivered",
                        ivars.name,
                        delivered.1 as f64 / seconds
                    ),
                );
                *delivered = (Instant::now(), 0);
            }
        }
        // Drop the pool lock before invoking `sink` (a `match` scrutinee would
        // keep the MutexGuard alive across the arms in Rust 2024).
        let copied = {
            let mut frames = ivars.frames.lock().unwrap_or_else(|e| e.into_inner());
            crate::FramePool::copy(&mut frames, &image)
        };
        match copied {
            Ok(Some(frame)) => (ivars.sink.frame)(frame, pts),
            Ok(None) => {} // Counted and warned by the pool ledger.
            Err(error) => (ivars.sink.stopped)(format!("camera frame isolation: {error:#}")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use objc2_core_media::kCMTimeInvalid;

    #[test]
    fn clamp_frame_duration_preserves_discrete_uvc_endpoints() {
        // Elgato 4K S 60p: 166666 * 100 ns -> 60.00024 fps (1/60 is 66.7 ns larger).
        let uvc60 = unsafe { CMTime::new(1_000_000, 60_000_240) };
        let got60 = clamp_frame_duration(60, uvc60, uvc60);
        assert_eq!(
            (got60.value, got60.timescale),
            (uvc60.value, uvc60.timescale)
        );
        assert_eq!(fps_from_duration(got60), Some(60));

        // Elgato 4K S 30p: 333333 * 100 ns -> 30.00003 fps (1/30 is 33.3 ns larger).
        let uvc30 = unsafe { CMTime::new(1_000_000, 30_000_030) };
        let got30 = clamp_frame_duration(30, uvc30, uvc30);
        assert_eq!(
            (got30.value, got30.timescale),
            (uvc30.value, uvc30.timescale)
        );
        assert_eq!(fps_from_duration(got30), Some(30));

        // Discrete 25p with non-unit timescale keeps the driver's exact representation.
        let uvc25 = unsafe { CMTime::new(1_000_000, 25_000_000) };
        let got25 = clamp_frame_duration(25, uvc25, uvc25);
        assert_eq!(
            (got25.value, got25.timescale),
            (uvc25.value, uvc25.timescale)
        );
        assert_eq!(fps_from_duration(got25), Some(25));

        // NTSC 59.94p discrete range clamps 60 fps down to 1001/60000.
        let ntsc60 = unsafe { CMTime::new(1001, 60_000) };
        let got_ntsc = clamp_frame_duration(60, ntsc60, ntsc60);
        assert_eq!((got_ntsc.value, got_ntsc.timescale), (1001, 60_000));
        assert_eq!(fps_from_duration(got_ntsc), Some(60));
    }

    #[test]
    fn clamp_frame_duration_honors_continuous_ranges_and_invalid_readback() {
        let min = unsafe { CMTime::new(1, 60) };
        let max = unsafe { CMTime::new(1, 15) };
        let mid = clamp_frame_duration(30, min, max);
        assert_eq!((mid.value, mid.timescale), (1, 30));
        assert_eq!(
            unsafe { clamp_frame_duration(120, min, max).compare(min) },
            0
        );
        assert_eq!(
            unsafe { clamp_frame_duration(10, min, max).compare(max) },
            0
        );

        assert_eq!(fps_from_duration(unsafe { kCMTimeInvalid }), None);
        assert_eq!(fps_from_duration(unsafe { CMTime::new(0, 60) }), None);
    }

    #[test]
    fn host_time_rejects_invalid_and_keeps_host_clock_timestamps() {
        let host = unsafe { CMClock::host_time_clock() };
        assert_eq!(host_time(unsafe { kCMTimeInvalid }, None), None);
        assert_eq!(host_time(unsafe { kCMTimeInvalid }, Some(&host)), None);
        let half = unsafe { CMTime::new(1, 2) };
        assert_eq!(host_time(half, None), Some(Time::from_nanos(500_000_000)));
        assert_eq!(
            host_time(half, Some(&host)),
            Some(Time::from_nanos(500_000_000))
        );
    }
}
