use std::any::TypeId;
use std::sync::{Arc, Mutex};
use std::thread;

const NUM: i32 = 25;

pub struct MyMessage {
    pub num: i32,
}

pub struct Stop();

struct MySubscriber {
    exec_proxy: pubsub::ExecutorProxy<dyn pubsub::Subscriber>,
    shared: Arc<Mutex<i32>>,
}

impl pubsub::Subscriber for MySubscriber {
    fn notify(&mut self, msg: pubsub::DataMsg) {
        if let Some(m) = msg.downcast_ref::<MyMessage>() {
            *self.shared.lock().unwrap() = m.num;
        } else if let Some(_) = msg.downcast_ref::<Stop>() {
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
    
    let shared21t = shared21.clone();
    let shared22t = shared22.clone();

    let routert = router.clone();
    let parker = thread::current();
    let join = thread::spawn(move || {
        let mut executor = pubsub::SimpleExecutor::new(&routert);
        let exec_proxy = executor.get_proxy();

        let sub21 = Box::new(MySubscriber {
            exec_proxy: exec_proxy.clone(),
            shared: shared21t,
        });
        exec_proxy.subscribe(sub21, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Stop>()
        ]);
        let sub22 = Box::new(MySubscriber {
            exec_proxy: exec_proxy.clone(),
            shared: shared22t,
        });
        exec_proxy.subscribe(sub22, vec![
            TypeId::of::<MyMessage>(),
            TypeId::of::<Stop>()
        ]);
        parker.unpark();
        executor.run();
        println!("Finished thread");
    });
    thread::park();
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
