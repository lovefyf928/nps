# 启动
## 服务端
下载完服务器压缩包后，解压，然后进入解压后的文件夹

- 执行安装命令

对于linux|darwin ```sudo ./nps install```

对于windows，管理员身份运行cmd，进入安装目录 ```nps.exe install```

首次启动前，编辑安装目录的 `conf/nps.conf`，将 `web_password` 设为独立密码，或保留模板并为 **NPS 服务进程** 设置 `NPS_WEB_PASSWORD`。仅在当前终端中导出的变量不一定会传递给系统服务。密码未配置时管理员无法登录。客户端可以用自己的密钥连接，使用配置文件时请为该客户端开启配置文件连接权限。仅共享注册需要另外设置 `NPS_PUBLIC_VKEY` 或 `public_vkey`。详见[升级和验证说明](security-hardening.md)。

- 启动

对于linux|darwin ```sudo nps start```

对于windows，管理员身份运行cmd，进入程序目录 ```nps.exe start```

```安装后windows配置文件位于 C:\Program Files\nps，linux和darwin位于/etc/nps```

停止和重启可用，stop和restart

**如果发现没有启动成功，可以使用`nps(.exe) stop`，然后运行`nps.(exe)`运行调试，或查看日志**(Windows日志文件位于当前运行目录下，linux和darwin位于/var/log/nps.log)
- 新模板仅在服务器回环地址监听管理端口。在服务器上访问 `http://127.0.0.1:8080`，或先用 `ssh -N -L 8080:127.0.0.1:8080 用户名@服务器` 建立隧道，再在本机访问这个地址。
- 使用 `admin` 和上一步配置的密码登录。升级已有安装时，检查旧的监听地址并轮换旧密码和密钥。
- 创建客户端

## 客户端
- 下载客户端安装包并解压，进入到解压目录
- 点击web管理中客户端前的+号，复制启动命令
- 执行启动命令，linux直接执行即可，windows将./npc换成npc.exe用**cmd执行**

如果使用`powershell`运行，**请将ip括起来！**

如果需要注册到系统服务可查看[注册到系统服务](/use?id=注册到系统服务)

## 版本检查
- 对客户端以及服务的均可以使用参数`-version`打印版本
- `nps -version`或`./nps -version`
- `npc -version`或`./npc -version`

## 配置
- 客户端连接后，在web中配置对应穿透服务即可
- 可以查看[使用示例](/example)
