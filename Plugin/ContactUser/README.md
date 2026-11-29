# ContactUser · 多端共享话题

用于已配对的桌面 VCPChat 和 VChat iOS build 27。桌面端需要支持共享消息、提醒回执、流订阅和删除协议；仅安装手机 IPA 不会自动升级桌面端。

在部署环境设置 `CONTACT_DEVICE_BINDINGS`：它是 JSON 对象，键为节点注册的安装 ID，值包含实际发布的 `tool` 名及允许写入的 Agent 名数组 `agents`。开启 `CONTACT_SHARED_TOPICS=true` 并重新加载服务。未绑定任何安装时不创建共享数据库；设备 ID 与聊天请求中的 ID 必须一致。分布式接入仅用于受信设备。

在心跳任务中加入 `{{VCPContactUser}}`。同一次触发复用投递 ID，更新历史不会改变设备排序。最近发言端离线时顺位；发送结果不明时先向原端查回执，避免双重提醒。需在手机锁屏后取回该轮生成时，可启用同仓库的 VChatReplySync。

[客户端版本与三端适配、配对和验收步骤](https://github.com/silk2onion/vcpchat-ios/blob/v0.3.6-beta.6/docs/shared-topics.md)
