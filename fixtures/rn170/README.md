# rn170 fixture：Java 写出的非 ASCII 设备路径树文件

- 文件：`java_tree_nonascii.tsfile`（487 字节，sha256 `d6f7fc9bdc158399e9921b5f12230ae811692584a2cb0d7d723dae0abf2275bb`）
- 来源：TsFile `rc/2.5.1` @ `bddd0821` Java 实现生成（RN-170 验证任务）
- 内容：树模型，device `root.测试.设备1`，测点 `温度`/`湿度`，10 行；
  时间戳 1000–1009，温度 20–29，湿度 50–59
- 用途：验证 C++/Python 能读取 Java 写出的非 ASCII 设备路径文件（RN-170 跨语言互读自动化）
- 复建命令（74，使用产品源码构建的 Java 类路径）：

```bash
cd /data/test/rn170
java -cp "classes:$(cat cp.txt)" Rn170Probe writeTree \
  <target>/java_tree_nonascii.tsfile "root.测试.设备1" "温度" "湿度" 10 1000 20 50
sha256sum <target>/java_tree_nonascii.tsfile   # 期望 d6f7fc9b…75bb
```

> 生成器源码：RN-170 任务目录 `scripts/Rn170Probe.java`（`writeTree` 分支）。
> 该 fixture 必须随读取方仓库提交，PLM 单用例派发时不依赖运行时跨程序生成。
