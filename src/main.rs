use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::Duration;
use std::sync::Arc;
use std::sync::Mutex;
use std::thread::Thread;

fn main() {
    let timer_future = TimerFuture::new(Duration::new(5, 0));
    let mut executor = Executor::new(timer_future);
    executor.run();
}

#[derive(Clone)]
struct TimerFuture {
    duration: Duration,
    done: Arc<Mutex<bool>>,
    started: bool,
    thread: Option<Arc<Mutex<Thread>>>
}

impl TimerFuture {
    pub fn new(duration: Duration) -> Self{
        Self { duration, done: Arc::new(Mutex::new(false)), started: false, thread:None}
    }
}

impl Future for TimerFuture {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if !this.started {
            if let Some(thread) = &this.thread {
                let duration = this.duration;  // Duration is Copy
                let done = Arc::clone(&this.done);
                let thread = Arc::clone(thread);
                thread::spawn(move || {
                    thread::sleep(duration);
                    *done.lock().unwrap() = true;
                    thread.lock().unwrap().unpark();
                });
                this.started = true;
                return Poll::Pending
            }
        }

        if *this.done.lock().unwrap() {
            Poll::Ready(())
        }  else {
            Poll::Pending
        }
    }
}

struct Executor {
    timer_future: TimerFuture,
}

impl Executor {
    pub fn new(timer_future: TimerFuture) -> Self {
        Self { timer_future }
    }

    fn run(&mut self) {
        self.timer_future.thread = Some(Arc::new(Mutex::new(thread::current())));

        let mut pinned_future = Box::pin(self.timer_future.clone());

        loop {
            let mut context = Context::from_waker(Waker::noop());
            match pinned_future.as_mut().poll(&mut context) {
                Poll::Ready(v) => return v,
                Poll::Pending => {
                    // park the current thread
                    thread::park()
                }
            }
        }
    }
}