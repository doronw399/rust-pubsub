mod pubsub;

use std::any::TypeId;

pub struct MyMessage {
    pub num: i32,
}

struct MySubscriber {
    exec_proxy: pubsub::ExecutorProxy,
}

impl pubsub::Subscriber for MySubscriber {
    fn notify(&mut self, msg: pubsub::DataMessage) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            println!("The num in the message is {}", m.num);
            self.exec_proxy.stop();
        }
    }
}

fn main() {
    simple_logger::init_with_level(log::Level::Trace).unwrap();
    let router = pubsub::Router::new();
    let mut executor = pubsub::SimpleExecutor::new(&router);
    let exec_proxy = executor.get_proxy();
    let sub = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
    });
    exec_proxy.subscribe(sub, vec![TypeId::of::<MyMessage>()]);
    router.publish(MyMessage { num: 32 });
    executor.run();
}
