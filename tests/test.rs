use std::any::TypeId;
use std::sync::{Arc, Mutex};
use std::thread;

const NUM: i32 = 25;

pub struct MyMessage {
    pub num: i32,
}

pub struct Stop();

struct MySubscriber {
    exec_proxy: pubsub::SyncExecutorProxy,
    shared: Arc<Mutex<i32>>,
}

impl pubsub::Subscriber for MySubscriber {
    fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            println!("Mysubscriber received MyMessage {}", m.num);
            *self.shared.lock().unwrap() = m.num;
        } else if let Some(_) = msg.downcast_ref::<Stop>() {
            println!("Mysubscriber received Stop");
            self.exec_proxy.stop();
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
    exec_proxy.subscribe(sub, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Stop>()
    ]);
    router.publish(MyMessage { num: NUM });
    router.publish(Stop());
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
    exec_proxy.subscribe(sub, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Stop>()
    ]);
    let join = thread::spawn(move || {
        router.publish(MyMessage { num: NUM });
        router.publish(Stop());
    });
    executor.run();
    join.join().unwrap();
    assert_eq!(*shared.lock().unwrap(), NUM);
}

#[test]
fn threaded_fan() {
    let router = pubsub::Router::new();
    let shared11 = Arc::new(Mutex::new(0));
    let shared12 = Arc::new(Mutex::new(0));
    let shared21 = Arc::new(Mutex::new(0));
    let shared22 = Arc::new(Mutex::new(0));

    let mut executor = pubsub::SimpleExecutor::new(&router);
    let exec_proxy = executor.get_proxy();

    let sub11 = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
        shared: shared11.clone(),
    });
    exec_proxy.subscribe(sub11, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Stop>()
    ]);
    let sub12 = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
        shared: shared12.clone(),
    });
    exec_proxy.subscribe(sub12, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Stop>()
    ]);
    let join = {
        let mut executor = pubsub::SimpleExecutor::new(&router);
        let exec_proxy = executor.get_proxy();

        let sub21 = Box::new(MySubscriber {
            exec_proxy: exec_proxy.clone(),
            shared: shared21.clone(),
        });
        exec_proxy.subscribe(sub21, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Stop>()
        ]);
        let sub22 = Box::new(MySubscriber {
            exec_proxy: exec_proxy.clone(),
            shared: shared22.clone(),
        });
        exec_proxy.subscribe(sub22, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Stop>()
        ]);
        
        let join = thread::spawn(move || {
            executor.run();
            println!("Finished thread");
        });
        join
    };
    router.publish(MyMessage { num: NUM });
    router.publish(Stop());
    executor.run();
    println!("Finished main run");
    join.join().unwrap();
    assert_eq!(*shared11.lock().unwrap(), NUM);
    assert_eq!(*shared12.lock().unwrap(), NUM);
    assert_eq!(*shared21.lock().unwrap(), NUM);
    assert_eq!(*shared22.lock().unwrap(), NUM);
}

struct Delete();

struct MySubscriberDelete {
    exec_proxy: pubsub::SyncExecutorProxy,
    shared: Arc<Mutex<i32>>,
    handle: Option<pubsub::Handle>,
}

impl MySubscriberDelete {
    fn new(exec_proxy: pubsub::SyncExecutorProxy, shared: Arc<Mutex<i32>>) -> Box<Self> {
        Box::new(MySubscriberDelete {
            exec_proxy,
            shared,
            handle: None
        })
    }
}

impl pubsub::Subscriber for MySubscriberDelete {
    fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            *self.shared.lock().unwrap() = m.num;
            println!("MySubscriberDelete received MyMessage {}", m.num);
        } else if let Some(_) = msg.downcast_ref::<Delete>() {
            self.exec_proxy.unsubscribe(self.handle.unwrap());
            println!("MySubscriberDelete received Unsubscibe");
        }
    }
    fn set_handle(&mut self, handle : pubsub::Handle) {
        self.handle = Some(handle);
    }
}

#[test]
fn threaded_remove() {
    simple_logger::SimpleLogger::new().init().unwrap();
    let router = pubsub::Router::new();
    let shared1d = Arc::new(Mutex::new(0));
    let shared1 = Arc::new(Mutex::new(0));
    let shared2d = Arc::new(Mutex::new(0));
    let shared2 = Arc::new(Mutex::new(0));

    let mut executor = pubsub::SimpleExecutor::new(&router);
    let exec_proxy = executor.get_proxy();

    let sub1d = MySubscriberDelete::new(
        exec_proxy.clone(),
        shared1d.clone(),
    );
    exec_proxy.subscribe(sub1d, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Delete>()
    ]);
    let sub1 = Box::new(MySubscriber {
        exec_proxy: exec_proxy.clone(),
        shared: shared1.clone(),
    });
    exec_proxy.subscribe(sub1, vec![
        TypeId::of::<MyMessage>(),
        TypeId::of::<Stop>()
    ]);
    let join = {
        let mut executor = pubsub::SimpleExecutor::new(&router);
        let exec_proxy = executor.get_proxy();

        let sub2d = MySubscriberDelete::new(
            exec_proxy.clone(),
            shared2d.clone(),
        );
        exec_proxy.subscribe(sub2d, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Delete>(),
        ]);
        let sub2 = Box::new(MySubscriber {
            exec_proxy: exec_proxy.clone(),
            shared: shared2.clone(),
        });
        exec_proxy.subscribe(sub2, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Stop>(),
        ]);
        
        let join = thread::spawn(move || {
            executor.run();
            println!("Finished thread");
        });
        join
    };
    const DNUM : i32 = 98;
    router.publish(MyMessage { num: NUM });
    router.publish(Delete());
    router.publish(MyMessage { num: DNUM });
    router.publish(Stop());
    executor.run();
    println!("Finished main run");
    join.join().unwrap();
    assert_eq!(*shared1d.lock().unwrap(), NUM);
    assert_eq!(*shared1.lock().unwrap(), DNUM);
    assert_eq!(*shared2d.lock().unwrap(), NUM);
    assert_eq!(*shared2.lock().unwrap(), DNUM);
}
