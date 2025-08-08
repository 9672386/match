#!/bin/bash

# Protobuf 编译脚本
# 用于编译 match-api 模块中的 .proto 文件

echo "开始编译 Protobuf 文件..."

# 检查 protoc 是否安装
if ! command -v protoc &> /dev/null; then
    echo "错误: protoc 未安装"
    echo "请运行以下命令安装:"
    echo "  macOS: brew install protobuf"
    echo "  Ubuntu: sudo apt-get install protobuf-compiler"
    echo "  Windows: 下载官方二进制文件"
    exit 1
fi

# 检查 protoc 版本
echo "protoc 版本: $(protoc --version)"

# 进入 match-api 目录
cd match-api

# 创建输出目录
mkdir -p target/generated-sources/protobuf/java

# 编译 .proto 文件
echo "编译 match.proto..."
protoc --java_out=target/generated-sources/protobuf/java \
       --proto_path=src/main/proto \
       src/main/proto/com/exchange/match/match.proto

if [ $? -eq 0 ]; then
    echo "✅ Protobuf 编译成功!"
    echo "生成的 Java 文件位置: target/generated-sources/protobuf/java/"
    
    # 显示生成的文件数量
    file_count=$(find target/generated-sources/protobuf/java -name "*.java" | wc -l)
    echo "生成了 $file_count 个 Java 文件"
    
    # 显示生成的文件列表
    echo "生成的文件列表:"
    find target/generated-sources/protobuf/java -name "*.java" | sort
else
    echo "❌ Protobuf 编译失败!"
    exit 1
fi

# 返回根目录
cd ..

echo ""
echo "下一步: 运行 'mvn clean compile' 来编译整个项目"
