# 准备好文件：spark, scala, spark-dpu, config

apt update
apt upgrade
apt install ca-certificates

# 可以选择换源

# 安装java
apt install openjdk-8-jdk-headless
java -version

# 安装scala-2.11.12
# tar -xvf scala-2.11.12.tgz 
# sudo mv scala-2.11.12 /usr/local/scala-2.11.12
# mv scala-2.11.12 /usr/local/scala-2.11.12
# ln -s /usr/local/scala-2.11.12 /usr/local/scala
# export PATH=$PATH:/usr/local/scala/bin
# source .bashrc
# scala -version

# 安装必要程序
apt install git maven curl

# 安装sbt
apt install gnupg
echo "deb https://repo.scala-sbt.org/scalasbt/debian /" | tee /etc/apt/sources.list.d/sbt_old.list
curl -sL "https://keyserver.ubuntu.com/pks/lookup?op=get&search=0x2EE0EA64E40A89B84B2DF73499E82A75642AC823" | apt-key add
apt-get update
apt-get install sbt

# 配置远程免密登录
apt install ssh-keygen
ssh-keygen -t rsa

# 先登录一次，进行认证，并确认信息正确
ssh pkuDPUHost1
ssh pkuDPUHost2
ssh-copy-id -i /root/.ssh/id_rsa.pub -p 6000 sjq@162.105.218.62
ssh-copy-id -i /root/.ssh/id_rsa.pub -p 6001 sjq@162.105.218.62
