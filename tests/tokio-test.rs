
use std::any::TypeId;
use std::sync::{Arc, Mutex};
use std::sync::atomic::{AtomicI32, Ordering};
use async_trait::async_trait;
use tokio::io::{ AsyncWriteExt, AsyncReadExt};
use pubsub::SubscriberAsync;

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
    handle: tokio::runtime::Handle,
    socket: tokio::net::unix::OwnedWriteHalf,
    task: tokio::task::JoinHandle<()>,
}

impl SendMessageSubscriber {
    fn new(handle: tokio::runtime::Handle, 
            router: Arc<pubsub::Router>, socket: tokio::net::UnixStream) ->Self {
        static COUNTER : AtomicI32 = AtomicI32::new(0);
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let (mut read_half, write_half) = socket.into_split();
        let task = handle.spawn(async move {
            loop {
                if let Ok(val) = read_half.read_i32().await {
                    println!("Received Message Through Pipe {}", id);
                    router.publish(MessageReceived { id, num: val });
                } else {
                    break;
                }
            }
        });
        Self {
            id,
            handle,
            socket : write_half,
            task
        }
    }
}

#[async_trait]
impl pubsub::SubscriberAsync for SendMessageSubscriber  {
    async fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<SendMessage>() {
            println!("Received SendMessage {}", self.id);
            self.socket.write_i32(m.num)
                .await
                .unwrap_or_default();
        }
    }
}

struct Completer {
    exec_proxy : pubsub::ExecutorProxyAsync,
    result : Arc<Mutex<Vec<Arc<MessageReceived>>>>
}

#[async_trait]
impl pubsub::SubscriberAsync for Completer {
    async fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Ok(m) = msg.downcast::<MessageReceived>() {
            println!("Received MessageReceived from {}", m.id);
            self.result.lock()
                .unwrap()
                .push(m.clone());
            self.exec_proxy.stop();
        }
    }
}

#[test]
fn tokio_data() {
    let router = pubsub::Router::new();
    let shared = Arc::new(Mutex::new(Vec::new()));
    let executor = pubsub::TokioExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    let runtime = executor.get_runtime_handle();
    let (sub1, sub2) = runtime.block_on(async {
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
        (sub1, sub2)
    });
    let comp = Box::new(Completer {
        exec_proxy: exec_proxy.clone(),
        result: shared.clone(),
    });

    exec_proxy.subscribe(sub1, vec![TypeId::of::<SendMessage>()]);
    exec_proxy.subscribe(sub2, vec![TypeId::of::<SendMessage>()]);
    exec_proxy.subscribe(comp, vec![TypeId::of::<MessageReceived>()]);
    router.publish(SendMessage { num: NUM });
    executor.run();
    let res = shared.lock().unwrap();
    assert_eq!(res.len(),2);
    assert_eq!((*res)[0].num,NUM);
    assert_eq!((*res)[1].num,NUM);
    assert_ne!((*res)[0].id, (*res)[1].id);
}

