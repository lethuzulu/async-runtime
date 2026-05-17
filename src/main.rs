use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::task::{Context, Poll, RawWaker, RawWakerVTable, Waker};
use std::thread;
use std::thread::Thread;
use std::time::Duration;

fn main() {
    // let timer_future = TimerFuture::new(Duration::new(5, 0));
    // let mut executor = Executor::new(timer_future);
    // executor.run();
}

#[derive(Clone)]
struct TimerFuture {
    duration: Duration,
    done: Arc<Mutex<bool>>,
    started: bool,
    thread: Option<Arc<Mutex<Thread>>>,
}

impl TimerFuture {
    pub fn new(duration: Duration) -> Self {
        Self {
            duration,
            done: Arc::new(Mutex::new(false)),
            started: false,
            thread: None,
        }
    }
}

impl Future for TimerFuture {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if !this.started {
            if let Some(thread) = &this.thread {
                let duration = this.duration; // Duration is Copy
                let done = Arc::clone(&this.done);
                let thread = Arc::clone(thread);
                thread::spawn(move || {
                    thread::sleep(duration);
                    *done.lock().unwrap() = true;
                    thread.lock().unwrap().unpark();
                });
                this.started = true;
                return Poll::Pending;
            }
        }

        if *this.done.lock().unwrap() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

struct Executor {
    futures: VecDeque<Pin<Box<dyn Future<Output = ()>>>>,
}

impl Executor {
    pub fn new() -> Self {
        Self {
            futures: VecDeque::new(),
        }
    }

    fn run(&mut self) {

        // Create a Waker
        let thread_ptr = &thread::current() as *const Thread as *const ();
        static VTABLE: RawWakerVTable = RawWakerVTable::new(clone, wake, wake_by_ref, drop);
        let raw_waker = RawWaker::new(thread_ptr, &VTABLE);

        let waker =unsafe {Waker::from_raw(raw_waker)};

        loop {
            if self.futures.is_empty() {
                break;
            }
            let futures = std::mem::take(&mut self.futures);
            let mut some_pending = false;




            // Create a Context
            let context = Context::from_waker(&waker);

            for mut future in futures {
                let mut context = Context::from_waker(Waker::noop());
                println!("polling a future");
                match future.as_mut().poll(&mut context) {
                    Poll::Ready(v) => {
                        println!("future completed");
                    } //if Ready just do nothing for now
                    Poll::Pending => {
                        // if Pending, insert back into the queue
                        println!("future pending, pushing back");
                        some_pending = true;
                        self.futures.push_back(future)
                    }
                }
            }



            // park the thread after the entire round of polling
            if some_pending {
                println!("all pending, parking thread");
                thread::park()
            }
        }
    }

    pub fn spawn(&mut self, future: impl Future<Output = ()> + 'static) {
        let pinned_future = Box::pin(future);

        self.futures.push_back(pinned_future);
    }
}

unsafe fn clone(data: *const ()) -> RawWaker {
    todo!()
}
unsafe fn wake(data: *const ()) {
    todo!()
}

unsafe fn wake_by_ref(data: *const ()) {
    todo!()
}
unsafe fn drop(data: *const ()) {
    todo!()
}
