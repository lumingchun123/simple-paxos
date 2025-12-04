# 共识协议Paxos的简单实现
[TOC]

## 实验目标
了解共识的运行过程，并动手实现共识协议Paxos。通过协议的运行保证所有参与节点以相同的顺序对所有的请求进行提交。


## 实验准备
### 实验系统：linux
* 由于测试会在linux系统下进行，可以直接在linux环境下开发，Windows可使用[WSL2](https://learn.microsoft.com/zh-cn/windows/wsl/install)或者虚拟机软件（Vmware，Virtualbox）创建虚拟机环境，也可以在Windows下进行开发，保证最终的提交版本能在linux下编译运行即可。
### Go语言
#### Go 简介
* Go（又称golang）是Google开发的一种静态强类型、编译型、并发型，并具有垃圾回收功能的编程语言，由于实验环境是在go环境下开发，因此需要预先对go的语法规则有个基本的了解。
#### Go 环境配置
* [GO安装教程](https://go.dev/doc/install)
* [GO modules项目依赖管理](https://go.dev/blog/using-go-modules)
    * `go env -w GO111MODULE=on`
* GO更换国内代理
    * `go env -w GOPROXY="https://goproxy.io"`
* [GO VSCode插件](https://code.visualstudio.com/docs/languages/go)  
![](https://notes.sjtu.edu.cn/uploads/upload_5c114a4e051e5436d469b6712bce1909.png)
#### Go 学习
* [GO之旅](https://tour.go-zh.org/welcome/1) 
* [GO文档](https://go.dev/doc/)
 

## 代码实现
### 基本定义
* 节点（node）：参与共识协议过程的一个进程。
* 提议（propose）：节点提议一组数据内容，参与共识协议的过程，确定是否提交，在本实验不考虑实际的含义，选择随机的内容进行提议。
* 提交（commit）：将完成decide的共识实例的数据持久化存储，在本实验为记录到log中。
### 实现目标
* 节点的每个"位置"（Sequence Number）代表一次共识的结果，通过实现的共识协议，保证以下性质：
    * 正确节点一个位置最多只有一个共识实例的结果
    ![](https://notes.sjtu.edu.cn/uploads/upload_385c05274ecf7ab689bfd0cbed1f1080.png)

    * 所有正确节点相同的位置必须有保证相同的共识实例结果

### 代码模板
* 代码模板：
    * `mylogger/`: 实现简单的日志记录功能
    * `myrpc/`: 实现简单的rpc功能，节点间通过rpc进行相互通信
    * `core/`: **待实现**的共识协议
    * `config/`: 保存节点的配置文件
    * `log/`: 保存节点的日志信息
    * `cmd/`: 保存可执行文件
    * `scripts/`: 测试和运行脚本
* 测试流程：
    1. `cd SimplePaxos/ && mkdir log`
    2. `cd cmd/ && make`
    3. `cd ../scripts/ && chmod +x *.sh` 
    4. `./run_nodes.sh [leader change timeout (sec)] [leader change interval (seq num)] [test time (sec)]`（测评时将设置为`10 100 50`，可自行调整用于代码调试）
    5. 等待运行结束
    6. `python3 check.py 5`
* 如果node运行过程中需要停止则运行`./stop_nodes.sh`
* 当编写你的代码的时候需要注意：
    * 固定为`5`节点规模的测试
    * `core/core.go`为共识核心部分
        * 节点`i`固定只广播给节点`i, (i-1) mod 5, (i-2) mod 5`，不能修改
        * 系统每经过`[leader change timeout (sec)]`时间后将主节点从节点`i`更换为节点`(i+1) mod 5`
        * 测试的通信模式如下图所示：  
        ![](https://notes.sjtu.edu.cn/uploads/upload_9383a21732d36c998dd3145bd5a894a2.png)
        * 主要需要实现的部分为**正常情况和换主情况下消息的发送和处理**
        * 自行添加任何其他需要的本地变量
    * `myrpc/message.go`中可添加消息包含的字段
    * 代码模板中其他的地方都可以在不影响测试的条件下进行修改
    * 需要保证`cmd/node.go`的输入参数形式与原始的一致
    * 保证`core/instance.go`中`getInstance()`和`commitInstance()`函数不变，关系到测试结果的检查
        * `getInstance()`: 生成一个实例，同时会将相关信息记录到日志中
        * `commitInstance()` : 当协议确定性的完成共识后进行调用，同时会将相关信息记录到日志中
* 调试：
    * 分布式程序一般debug的模式是通过日志进行分析(测试中也是通过日志来检测协议的正确性)，可以在关键步骤进行日志打印，逐渐缩小范围定位出问题的代码
    * 在本地环境下，可使用[Vscode Debug](https://code.visualstudio.com/docs/editor/debugging#_multitarget-debugging)调试多个进程
## 评价标准

测试会在5节点规模下进行测试，通过`./run_nodes.sh 10 100 50`运行共识协议之后对各个节点的日志使用`python3 check.py 5`进行分析，对以下指标进行检测:
* 提交数量：不同节点提交的提议数量是否符合测试模式
* 有效性（Validity）：节点提交的提议一定被某个节点提出过
* 安全性（Safety）：节点之间提交的提议顺序是否一致

## 学习路线
* 学习GO
* 了解代码模板和基本的测试模式
* 着手实现

## 补充说明——代码细节
* `core/instance.go`：
    * 每个节点`i`会有一个实例日志`log/instanceLog{i}.log`，在其中记录运行过程中共识实例的生成和提交，该日志将用于最终的检测
    * `getInstance()`：生成共识实例，并记录到实例日志中
    * `commitInstance()`：提交共识实例，并在记录到实例日志中
    * 此部分均已实现，不需要修改
* `core/core.go`：
    * 可以将`type Consensus`理解为一个类（Class），所有带有`(c *Consensus)`的函数则可视作该类的函数
    * `sendMessage(msg *myrpc.ConsensusMsg, id int)`：向指定的节点`id`发送消息`msg`
    * `broadcastMessage(msg *myrpc.ConsensusMsg)`：节点`i`向节点`i, (i-1) mod 5, (i-2) mod 5`广播消息`msg`
    * 每个节点`i`会有一个运行日志`log/node{i}.log`，可在带有`(c *Consensus)`的函数中调用`c.logger.DPrintf()`来打印日志
    * `handleDecide()`：处理DECIDE消息，当收到一个共识实例的DECIDE消息时，说明该共识实例已经完成decide，然后调用`commitInstance()`函数将其提交写入实例日志中
        * 变量`instances`用于记录已经提交的实例，变量`instanceBuffer`用于记录已经decide但是还不能提交的共识实例
        * 此处为了保证所有节点的提交顺序相同，对于共识实例`Seq`，只有当所有共识实例`Seq' < Seq`都提交了，共识实例`Seq`才能够提交，因此如果存在暂时无法提交的共识实例将被储存在`instanceBuffer`中
        * 此部分已实现，不需要修改
    * 需要实现的消息处理函数为`handleRead()`，`handleGather()`，`handleImpose()`，`handleAck()`
    * `proposeLoop()`：
        * 主节点提出共识实例的循环，当主节点发现当前共识实例已经decide才能提出下一个共识实例，每个节点在担任主节点期间最多提出`[leader change interval (seq num)]`个提议，此部分已实现，不需要修改
        * 需要实现的部分为**如果此时是新更换的主节点，则需要先通过Read阶段学习到之前每个seq num上的共识实例并重新impose它们**
* `myrpc/message.go`：可在`type ConsensusMsg`中添加需要的消息字段
