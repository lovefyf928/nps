# 服务端配置文件
- /etc/nps/conf/nps.conf

名称 | 含义
---|---
web_port | web管理端口
web_ip | 新模板为 `127.0.0.1`。与网桥共用端口时使用网桥的共享监听器，要求本机访问时请使用独立管理端口
web_password | 新模板从服务进程环境变量 `NPS_WEB_PASSWORD` 读取，也可直接替换为独立密码。账号或密码为空或仅含空白字符时，管理员无法通过账号密码登录
web_username | Web 管理账号
web_base_url | web管理主路径,用于将web管理置于代理子路径后面
bridge_port  | 服务端客户端通信端口
https_proxy_port | 域名代理https代理监听端口
http_proxy_port | 域名代理http代理监听端口
auth_key | Web API 密钥。未设置、为空或仅含空白字符时，禁用 API 签名认证和密钥获取，已登录的 Web 会话仍可使用
bridge_type|客户端与服务端连接方式kcp或tcp
public_vkey | 新模板从服务进程环境变量 `NPS_PUBLIC_VKEY` 读取。留空时不创建共享客户端，仍可用各客户端自己的密钥连接
ip_limit|是否限制ip访问，true或false或忽略
flow_store_interval|服务端流量数据持久化间隔，单位分钟，忽略表示不持久化
allow_ports | 允许开启的监听端口，例如 `9001-9009,10001`。留空不限制，格式错误时拒绝所有受限制的端口
log_level|日志输出级别
auth_crypt_key | 获取服务端 authKey 时的 AES 加密密钥，须为 16 字节且不能全为空白字符
p2p_ip| 服务端Ip，使用p2p模式必填
p2p_port|p2p模式开启的udp端口
pprof_ip|debug pprof 服务端ip
pprof_port|debug pprof 端口
disconnect_timeout|客户端连接超时，单位 5s，默认值 60，即 300s = 5mins
