use std::any::TypeId;
use std::sync::{Arc, Mutex};
use std::thread;

const NUM: i32 = 25;

pub struct MyMessage {
    pub num: i32,
}

struct MySubscriber {
    exec_proxy: pubsub::ExecutorProxy<dyn pubsub::Subscriber>,
    shared: Arc<Mutex<i32>>,
}

impl pubsub::Subscriber for MySubscriber {
    fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            self.exec_proxy.stop();
            *self.shared.lock().unwrap() = m.num;
        }
    }
}

#[test]
fn simple() {
    let router = pubsub::Router::new();
    let shared = Arc::new(Mutex::new(0));
    let mut executor = pubsub::SimpleExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    let sub = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
        shared: shared.clone(),
    });
    exec_proxy.subscribe(sub, vec![TypeId::of::<MyMessage>()]);
    router.publish(MyMessage { num: NUM });
    executor.run();
    assert_eq!(*shared.lock().unwrap(), NUM);
}

#[test]
fn threaded() {
    let router = pubsub::Router::new();
    let shared = Arc::new(Mutex::new(0));
    let mut executor = pubsub::SimpleExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    let sub = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
        shared: shared.clone(),
    });
    exec_proxy.subscribe(sub, vec![TypeId::of::<MyMessage>()]);
    let join = thread::spawn(move || {
        router.publish(MyMessage { num: NUM });
    });
    executor.run();
    join.join().unwrap();
    assert_eq!(*shared.lock().unwrap(), NUM);
}

//----------------------------------------
use async_trait::async_trait;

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
