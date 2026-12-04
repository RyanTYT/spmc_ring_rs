/*
Restrictions:
- Cannot delete consumer erratically after adding - can only decrement from latest added consumer
- Can talk about Relax -> Acquire ordering on line 208
- Can talk about loom + mrsi testing
- Want to build
    - naive lock implementation: compare w this
    - implementation without CacheAligned - check memory thruput
    - implementation without caching of pointer in producer
*/

#[cfg(feature = "loom")]
use loom::cell::UnsafeCell;
#[cfg(feature = "loom")]
use loom::sync::Arc;
#[cfg(feature = "loom")]
use loom::sync::atomic::{AtomicUsize, Ordering};

#[cfg(not(feature = "loom"))]
use std::cell::UnsafeCell;
use std::marker::PhantomPinned;
use std::sync::Arc;
#[cfg(not(feature = "loom"))]
use std::sync::atomic::{AtomicUsize, Ordering};

use std::ops::Deref;

// const SPMC_RING_SIZE: usize = 2_usize.pow(3);
// const NUM_CONSUMERS: usize = 4_usize;

// Align to 64 bytes to protect against 64B prefetching & 64B cache lines - on i7
#[repr(align(128))]
pub struct CacheAligned<T>(pub T);

impl<T> Deref for CacheAligned<T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

// Manual Sync/Send implementation since we use UnsafeCell
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Sync
    for SpmcRingBuffer<T, CAPACITY, NUM_CONSUMERS>
{
}
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Sync
    for SpmcRingBufferProducer<T, CAPACITY, NUM_CONSUMERS>
{
}
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Sync
    for SpmcRingBufferConsumer<T, CAPACITY, NUM_CONSUMERS>
{
}
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Send
    for SpmcRingBuffer<T, CAPACITY, NUM_CONSUMERS>
{
}
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Send
    for SpmcRingBufferProducer<T, CAPACITY, NUM_CONSUMERS>
{
}
unsafe impl<T: Send, const CAPACITY: usize, const NUM_CONSUMERS: usize> Send
    for SpmcRingBufferConsumer<T, CAPACITY, NUM_CONSUMERS>
{
}

pub struct SpmcRingBuffer<T, const CAPACITY: usize, const NUM_CONSUMERS: usize> {
    heads: [CacheAligned<AtomicUsize>; NUM_CONSUMERS],
    tail: CacheAligned<AtomicUsize>,
    num_producers: AtomicUsize,
    num_consumers: AtomicUsize,

    // Unpadded read-only fields packed together
    // UnsafeCell -> allow for mutation of elements across threads - without self being mutable
    // reference + data directly in struct
    // buffer: UnsafeCell<[Option<T>; CAPACITY]>,
    buffer: [UnsafeCell<Option<T>>; CAPACITY],
    _pin: PhantomPinned,
}

impl<T: Clone, const CAPACITY: usize, const NUM_CONSUMERS: usize>
    SpmcRingBuffer<T, CAPACITY, NUM_CONSUMERS>
{
    const CHECK: () = assert!(
        CAPACITY.is_power_of_two(),
        "SpmcRingBuffer CAPACITY must be a power of two"
    );

    pub fn new() -> Self {
        let () = Self::CHECK;
        Self {
            #[cfg(feature = "loom")]
            heads: std::array::from_fn(|_| CacheAligned(AtomicUsize::new(0))),
            #[cfg(not(feature = "loom"))]
            heads: [const { CacheAligned(AtomicUsize::new(0)) }; NUM_CONSUMERS],
            tail: CacheAligned(AtomicUsize::new(0)),
            num_producers: AtomicUsize::new(0),
            num_consumers: AtomicUsize::new(0),
            #[cfg(feature = "loom")]
            buffer: std::array::from_fn(|_| UnsafeCell::new(None)),
            #[cfg(not(feature = "loom"))]
            buffer: [const { UnsafeCell::new(None) }; CAPACITY],
            _pin: PhantomPinned,
        }
    }

    pub fn get_new_producer(
        self: &Arc<Self>,
    ) -> Option<SpmcRingBufferProducer<T, CAPACITY, NUM_CONSUMERS>> {
        if let Err(_) = self.num_producers.compare_exchange(
            0,
            1,
            Ordering::Acquire,
            Ordering::Relaxed, // check if Acquire here makes a diff
        ) {
            return None;
        }

        let heads = self.heads.as_ptr() as *mut CacheAligned<AtomicUsize>;
        let tail = &self.tail.0 as *const AtomicUsize;
        let buffer = self.buffer.as_ptr() as *mut UnsafeCell<Option<T>>;
        let last_slowest_head = UnsafeCell::new(0_usize);
        let num_consumers = &self.num_consumers as *const AtomicUsize;
        Some(SpmcRingBufferProducer {
            last_slowest_head,
            heads,
            tail,
            buffer,

            num_consumers,
            _underlying_buffer_ptr: Arc::clone(self),
        })
    }

    pub fn get_new_consumer(
        self: &Arc<Self>,
    ) -> Option<SpmcRingBufferConsumer<T, CAPACITY, NUM_CONSUMERS>> {
        let mut current_consumers = self.num_consumers.load(Ordering::Acquire);
        loop {
            // 1. Guard check: Reject if maximum consumers reached
            if current_consumers >= NUM_CONSUMERS {
                return None;
            }

            // 2. Atomic CAS to reserve a consumer slot safely
            match self.num_consumers.compare_exchange_weak(
                current_consumers,
                current_consumers + 1,
                Ordering::Release,
                Ordering::Relaxed, // check if Acquire here makes a diff
            ) {
                Ok(_) => break,
                Err(actual) => current_consumers = actual, // Retry with updated count
            }
        }

        let head = unsafe {
            let head_ptr = self.heads.as_ptr() as *mut CacheAligned<AtomicUsize>;
            head_ptr.add(current_consumers)
        };
        let tail = &self.tail.0 as *const AtomicUsize;
        let cached_tail = UnsafeCell::new(self.tail.0.load(Ordering::Acquire));
        let buffer = self.buffer.as_ptr() as *mut UnsafeCell<Option<T>>;
        Some(SpmcRingBufferConsumer {
            head,
            tail,
            cached_tail,
            buffer,

            #[cfg(feature = "test-hooks")]
            id: current_consumers,

            _underlying_buffer_ptr: Arc::clone(self),
        })
    }
}

pub struct SpmcRingBufferProducer<T, const CAPACITY: usize, const NUM_CONSUMERS: usize> {
    last_slowest_head: UnsafeCell<usize>,
    heads: *mut CacheAligned<AtomicUsize>,
    tail: *const AtomicUsize,
    buffer: *mut UnsafeCell<Option<T>>,

    num_consumers: *const AtomicUsize,

    _underlying_buffer_ptr: Arc<SpmcRingBuffer<T, CAPACITY, NUM_CONSUMERS>>,
}

impl<T: Clone, const CAPACITY: usize, const NUM_CONSUMERS: usize>
    SpmcRingBufferProducer<T, CAPACITY, NUM_CONSUMERS>
{
    #[cfg(feature = "test-hooks")]
    pub fn cached_min_consumer_index(&self) -> usize {
        unsafe {
            let last_slowest_head_ptr = self.last_slowest_head.get();
            #[cfg(feature = "loom")]
            let val = last_slowest_head_ptr.with(|v| unsafe { *v });
            #[cfg(not(feature = "loom"))]
            let val = last_slowest_head_ptr.read();

            val
        }
    }

    #[cfg(feature = "test-hooks")]
    pub fn true_min_consumer_index(&self) -> usize {
        unsafe {
            let num_consumers = (&*self.num_consumers).load(Ordering::Acquire);
            let current_slowest_head = {
                let mut slowest_head = usize::MAX;
                let mut head = self.heads;
                for _ in 0..num_consumers {
                    let head_ptr = &*head;
                    // in consumer - there is no write so no reordering is required
                    let head_idx = (*head_ptr).load(Ordering::Relaxed);
                    slowest_head = slowest_head.min(head_idx);
                    head = head.add(1); // not sure if need to add actual number of bytes - need to
                    // confirm
                }
                slowest_head
            };
            current_slowest_head
        }
    }

    pub fn try_push(&self, item: T) -> Result<(), T> {
        let tail = unsafe { (*self.tail).load(Ordering::Relaxed) };

        // get earliest head - cached, and if cached is full, then check updated values
        unsafe {
            let num_consumers = (&*self.num_consumers).load(Ordering::Acquire);
            #[cfg(not(feature = "loom"))]
            let last_slowest_head_ptr = self.last_slowest_head.get();
            #[cfg(feature = "loom")]
            let last_slowest_head = self.last_slowest_head.with(|v| *v);
            #[cfg(not(feature = "loom"))]
            let last_slowest_head = last_slowest_head_ptr.read();
            // wrapping_sub: the zero-consumer guard below prevents the
            // usize::MAX poison, but a stale cached head must not be able
            // to underflow this subtraction either.
            if tail.wrapping_sub(last_slowest_head) == CAPACITY {
                let current_slowest_head = {
                    let mut slowest_head = usize::MAX;
                    let mut head = self.heads;
                    for _ in 0..num_consumers {
                        let head_ptr = &*head;
                        let head_idx = head_ptr.load(Ordering::Acquire);
                        slowest_head = slowest_head.min(head_idx);
                        head = head.add(1);
                    }
                    slowest_head
                };
                if last_slowest_head == current_slowest_head || num_consumers == 0 {
                    return Err(item);
                }

                #[cfg(feature = "loom")]
                self.last_slowest_head
                    .with_mut(|v| *v = current_slowest_head);
                #[cfg(not(feature = "loom"))]
                last_slowest_head_ptr.write(current_slowest_head);
            }
        };

        // write data
        unsafe {
            let position_ptr = self.buffer.add(tail & (CAPACITY - 1));
            #[cfg(not(feature = "loom"))]
            std::ptr::replace((*position_ptr).get(), Some(item));
            #[cfg(feature = "loom")]
            (&*position_ptr).with_mut(|p| *p = Some(item));
        }

        // update tail pointer
        unsafe {
            (*self.tail).store(tail + 1_usize, Ordering::Release);
        }

        Ok(())
    }

    pub fn push(&self, item: T) {
        let mut item = item;
        let mut backoff_num = 1;
        loop {
            match self.try_push(item) {
                Ok(()) => return,
                Err(returned) => {
                    item = returned;
                    for _ in 0..backoff_num {
                        std::hint::spin_loop();
                        // thread::yield_now();
                    }
                    backoff_num += 1;
                }
            }
        }
    }
}

pub struct SpmcRingBufferConsumer<T, const CAPACITY: usize, const NUM_CONSUMERS: usize> {
    head: *mut CacheAligned<AtomicUsize>,
    tail: *const AtomicUsize,
    cached_tail: UnsafeCell<usize>,
    buffer: *mut UnsafeCell<Option<T>>,

    #[cfg(feature = "test-hooks")]
    id: usize,

    _underlying_buffer_ptr: Arc<SpmcRingBuffer<T, CAPACITY, NUM_CONSUMERS>>,
}

impl<T: Clone, const CAPACITY: usize, const NUM_CONSUMERS: usize>
    SpmcRingBufferConsumer<T, CAPACITY, NUM_CONSUMERS>
{
    #[cfg(feature = "test-hooks")]
    pub fn id(&self) -> usize {
        return self.id;
    }

    pub fn try_pop(&self) -> Option<T> {
        let head = unsafe { (*self.head).load(Ordering::Relaxed) };

        let cached_tail = unsafe {
            let cached_tail_ptr = self.cached_tail.get();
            #[cfg(feature = "loom")]
            let val = cached_tail_ptr.with(|v| unsafe { *v });
            #[cfg(not(feature = "loom"))]
            let val = cached_tail_ptr.read();

            val
        };
        if cached_tail - head == 0 {
            let tail = unsafe { (*self.tail).load(Ordering::Acquire) };
            // ring buffer is actually empty
            if cached_tail == tail {
                return None;
            }

            unsafe {
                #[cfg(feature = "loom")]
                self.cached_tail.with_mut(|v| unsafe { *v = tail });
                #[cfg(not(feature = "loom"))]
                self.cached_tail.get().write(tail);
            }
        }

        // read data
        #[cfg(feature = "loom")]
        let val = unsafe {
            let position_ptr = self.buffer.add(head & (CAPACITY - 1));
            (&*position_ptr).with(|v| (*v).clone())
        };
        #[cfg(not(feature = "loom"))]
        let val = unsafe {
            let position_ptr = self.buffer.add(head & (CAPACITY - 1));
            (*(*position_ptr).get()).clone()
        };

        // update head pointer - syncs with previous read statement
        unsafe {
            (*self.head).store(head + 1_usize, Ordering::Release);
        }

        val
    }

    pub fn pop(&self) -> T {
        let mut backoff_num = 1;
        loop {
            match self.try_pop() {
                Some(item) => return item,
                None => {
                    for _ in 0..backoff_num {
                        std::hint::spin_loop();
                        // thread::yield_now();
                    }
                    backoff_num += 1;
                }
            }
        }
    }
}
