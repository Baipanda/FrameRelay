# FrameRelay

Linux 单机帧分发与录制实验。包含两条独立路径：独立进程使用 Unix 域套接字和 memfd 做多订阅者分发；父子进程使用 SPSC 环形队列做拷贝对比。两者的基准不能混用。配套 [ChronoLog](https://github.com/Baipanda/ChronoLog)。

## 两个仓库一起运行

Linux x86-64，GCC 9+、CMake 3.16+、Python 3.8+、zlib 开发包。两个仓库在同一父目录时，从父目录执行下面的命令。

```sh
for project in FrameRelay ChronoLog; do
  cmake -S "$project" -B "$project/build" -DCMAKE_BUILD_TYPE=Release
  cmake --build "$project/build" -j2
  (cd "$project/build" && ctest --output-on-failure)
done
timeout 30 python3 FrameRelay/roundtrip.py FrameRelay/build ChronoLog/build/archive
```

联调脚本使用临时目录和独立套接字名。模拟相机发 120 帧，每帧 64 KiB，间隔时间戳为 10 ms。一个预览端故意不排空输出，另一个订阅端把数据交给录制进程。每 8 帧同步一次，1 MiB 分段，共 8 段。关闭录制进程后，读取 [300000, 690000] 微秒，经过 playback 主题重新发布，末端逐字节核对 40 帧。一次实测访问 3 个段，扫描 41 条，最后一条用于判断超过上界。

```text
camera → broker ┬→ preview (latest)
                └→ recorder (record) → pipe → archive record
archive replay → pipe → publisher → broker → playback subscriber
```

管道协议为小端 uint64 时间戳（微秒）、uint32 负载长度、1 B 至 1 MiB 的原始数据。每个流对应一个主题，文件里不保存主题名。

## 手动运行

在本仓库编译后，分别启动下面三个终端。第三个终端的输入为上述二进制帧流，也可由 archive replay 生成。

```sh
./build/broker demo
./build/frame demo sub camera 0 latest > preview.bin
./build/frame demo pub camera < frames.bin
./build/frame demo stats
```

订阅参数为主题、接收帧数（0 表示持续接收）、策略、可选的处理延迟毫秒数。看到 ready 后再发布。固定接收条数时，如果发生丢帧，需要继续发布才能退出。

|策略|订阅者还没确认上一帧时|
|---|---|
|drop|跳过新到帧|
|latest|最多暂存一个共享引用，用最新帧覆盖待发送帧|
|record|每个主题一个录制订阅者，发布者等待确认，并发发布请求会被拒绝|

### 从一帧追踪资源生命周期

1. client.cpp 创建 memfd，映射并填充后撤销写映射，加上禁止写入及改变大小的 seals。
2. wire.hpp 用 SOCK_SEQPACKET 传递 64 字节本机控制消息及 SCM_RIGHTS 描述符。Broker 校验长度、文件类型及 seals，不映射帧正文。每个接收端以只读方式映射同一个文件。
3. broker.cpp 用 poll 驱动连接。每个订阅者至多一帧在途。对 record 复制发布端套接字描述符以避免连接号复用，ACK 后释放，录制连接中断时回送失败。预览不会拖住录制。
4. stats 中 published 是接纳的帧数，delivered 按订阅者计发送次数，dropped 统计忙时丢弃、覆盖和发送失败；待发送引用随断连释放，未计入 dropped。

边界：仅面向同用户的可信本机进程，最多 128 个连接。record 确认的是订阅端写完输出流，不保证磁盘持久化。录制订阅者未注册时不会自动缓存；已注册但卡住时发布会等待，调用方需设置外部超时。每帧一次 memfd 分配，进出管道仍有拷贝。

**排查练习**　读 test_bus.py 中录制端被终止的用例，在发送确认前暂停订阅端，观察 /proc 下各进程的 fd 数。尝试增加确认超时，并验证旧确认不会错误释放下一帧。

## 父子进程基准

## 构建与运行

Linux、C++17、CMake 3.16+。使用 CMake 3.22 测试。

```sh
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build -j2
(cd build && ctest --output-on-failure)
./build/relay bench
```

## 从一帧数据读懂 ring.hpp

1. 在 fork 前构造 Ring。匿名共享映射由父子进程继承。槽内只放定长数据，不能放指向普通堆内存的指针。
2. 生产者取 head，检查与 tail 的无符号距离。满时可等待，也可以用 Policy::reject 拒绝新帧。容量是 2 的幂，计数器回绕后掩码仍对应正确槽位。
3. send 回调返回后，以 release 发布 head。消费者 acquire 读取 head 后才能看见已填充的帧。反方向的 tail 同步保证消费完成才允许复用。
4. 空或满时用共享 futex 等待观测到的旧值。入睡前值已变化会得到 EAGAIN，循环重查。单次等待上限一秒，超时返回给调用方。每次推进都执行唤醒，代价是额外系统调用。

```cpp
relay::Ring<int, 8> frames; // fork 前创建
// 生产者进程
auto result = frames.send([](int& slot) { slot = 42; });
// 消费者进程
auto status = frames.receive([](const int& slot) { /* 使用 slot */ });
```

回调不可重入或保存引用。抛异常不会推进游标，重试消费时要注意重复副作用。仅适用于 Linux 上具备进程间可见的无锁 32 位原子操作的平台。不支持独立启动、广播、崩溃后的自动接管或硬实时保证。

## 可复现实验

Linux x86-64，Hygon C86 7380，GCC 9.4 Release。每轮 5000 帧，每帧 256 KiB，8 槽，未绑核。生产端填满全部字节，消费端校验序号与首尾字节。延迟从开始填充到接收端抽查完成，含排队。每轮先 copy 后 direct，未控制缓存和调度干扰。

|路径|三轮帧率（帧/秒）|三轮 P99（微秒）|
|---|---|---|
|本地填充后 memcpy|45832 / 44614 / 42382|42.28 / 45.65 / 47.37|
|直接写入共享槽|90926 / 88367 / 99527|25.36 / 27.62 / 22.03|

4 KiB 的 direct 帧率在 35 万到 158 万之间波动，不能从单次运行推断固定收益。test 单独逐字节校验 2 万帧，并覆盖计数回绕、满队列、空队列超时和异常回调。

**动手练习**　把消费者改成每帧休眠 2 ms，分别统计阻塞和拒绝模式的丢帧数、队列等待与 P99。再把槽位从 8 改成 64，解释为什么更深的队列可能让画面更旧。
