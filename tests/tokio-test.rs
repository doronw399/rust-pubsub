use async_trait::async_trait;
use std::any::TypeId;
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

const NUM: i32 = 25;

struct SendMessage {
    num: i32,
}

struct MessageReceived {
    id: i32,
    num: i32,
}

struct SendMessageSubscriber {
    id: i32,
    socket: tokio::net::unix::OwnedWriteHalf,
}

impl SendMessageSubscriber {
    fn new(
        handle: tokio::runtime::Handle,
        router: Arc<pubsub::Router>,
        socket: tokio::net::UnixStream,
    ) -> Self {
        static COUNTER: AtomicI32 = AtomicI32::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let (mut read_half, write_half) = socket.into_split();
        handle.spawn(async move {
            loop {
                if let Ok(val) = read_half.read_i32().await {
                    println!("Received Message Through Pipe {}", id);
                    router.publish_async(MessageReceived { id, num: val }).await;
                } else {
                    break;
                }
            }
        });
        Self {
            id,
            socket: write_half,
        }
    }
}

#[async_trait(?Send)]
impl pubsub::SubscriberAsync for SendMessageSubscriber {
    async fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<SendMessage>() {
            println!("Received SendMessage {}", self.id);
            self.socket.write_i32(m.num).await.unwrap_or_default();
        }
    }
}

struct Completer {
    exec_proxy: pubsub::AsyncExecutorProxy,
    result: Arc<Mutex<Vec<Arc<MessageReceived>>>>,
}

#[async_trait(?Send)]
impl pubsub::SubscriberAsync for Completer {
    async fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Ok(m) = msg.downcast::<MessageReceived>() {
            println!("Received MessageReceived from {}", m.id);
            let mut v = self.result.lock().unwrap();
            v.push(m.clone());
            if v.len() == 2 {
                self.exec_proxy.stop().await;
            }
        }
    }
}

#[test]
fn tokio_data() {
    let router = pubsub::Router::new();
    let shared = Arc::new(Mutex::new(Vec::new()));
    let executor = pubsub::TokioExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    let runtime = executor.get_runtime_handle().clone();
    executor.run(async || {
        let (sock1, sock2) = tokio::net::UnixStream::pair()
            .expect("Failed to create UnixStream pair - ensure IO driver is enabled");

        let sub1 = Box::new(SendMessageSubscriber::new(
            runtime.clone(),
            router.clone(),
            sock1,
        ));
        let sub2 = Box::new(SendMessageSubscriber::new(
            runtime.clone(),
            router.clone(),
            sock2,
        ));
        let comp = Box::new(Completer {
            exec_proxy: exec_proxy.clone(),
            result: shared.clone(),
        });
        exec_proxy
            .subscribe(sub1, vec![TypeId::of::<SendMessage>()])
            .await;
        exec_proxy
            .subscribe(sub2, vec![TypeId::of::<SendMessage>()])
            .await;
        exec_proxy
            .subscribe(comp, vec![TypeId::of::<MessageReceived>()])
            .await;
        router.publish_async(SendMessage { num: NUM }).await;
    });
    let res = shared.lock().unwrap();
    assert_eq!(res.len(), 2);
    assert_eq!((*res)[0].num, NUM);
    assert_eq!((*res)[1].num, NUM);
    assert_ne!((*res)[0].id, (*res)[1].id);
}

//----------------------------------------

pub struct MyMessage {
    pub num: i32,
}

struct MySubscriberAsync {
    exec_proxy: pubsub::ExecutorProxy<dyn pubsub::SubscriberAsync>,
    shared: Arc<Mutex<i32>>,
}

#[async_trait(?Send)]
impl pubsub::SubscriberAsync for MySubscriberAsync {
    async fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            *self.shared.lock().unwrap() = m.num;
            self.exec_proxy.stop().await;
        }
    }
}

#[test]
fn tokio() {
    let router = pubsub::Router::new();
    let shared = Arc::new(Mutex::new(0));
    let executor = pubsub::TokioExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    executor.run(async || {
        let sub = Box::new(MySubscriberAsync {
            exec_proxy: exec_proxy.clone(),
            shared: shared.clone(),
        });
        exec_proxy
            .subscribe(sub, vec![TypeId::of::<MyMessage>()])
            .await;
        router.publish_async(MyMessage { num: NUM }).await;
    });
    assert_eq!(*shared.lock().unwrap(), NUM);
}
