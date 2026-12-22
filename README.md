# 面向对象程序设计课程仓库

保留 Assignment1、课程资料和期中汇报；大作业选择 **4.2 基于异构系统的缺陷迁移**。

- `course-project/platform/`：课程平台源码，基于上游 **main** 的 `e000f5c0e07d929be06f81b4616841690ad513d3`，未引入 dev/iscas。
- `course-project/docs/`：4.2 范围、现状与环境说明。
- `course-project/scripts/`：WSL 安装、构建和本地启动脚本。
- `course-project/infra/`：本地数据库与 Redis 配置。
- `期中汇报/`：已有报告初稿、架构分析与 PPT。

先阅读 [开发环境](course-project/docs/开发环境.md)。4.2 的独立服务 [svc-defect-transfer](course-project/platform/svc-defect-transfer/README.md) 已支持 15 条模板导入、带证据的画像、五条模板的条件匹配和审核计划生成。真实实验和离线判定由独立脚本完成。

[五条缺陷模板验证](course-project/docs/五条缺陷模板验证.md)汇总 T03、T10、T11、T12、T13 的角色绑定、原始证据、实验变体与人工评审表。运行 `python -B course-project/scripts/template_verdict.py` 即可离线复核。T10 重投后未重复入账，T11 原版长时组复现缺失，另外三条在明确构造的实验条件下复现。

[T11 验证与修复对照](course-project/docs/T11验证.md)记录了 2026 年 12 月 21 日的三组实验。短时丢包未触发缺陷。长时丢包下原版 3 笔模拟支付成功后，恢复 45 秒仍有 3 笔未入库。实验修复版将明确失败的消息落盘补发，3 笔全部入库，客户端仍然超时。另保留 [11 月首次诊断](course-project/docs/T11首次真实实验记录.md) 及其证据边界。

在 WSL 中可用 `bash course-project/scripts/dev.sh test-defect` 测试，启动 `svc-defect-transfer` 后运行 `bash course-project/scripts/dev.sh demo-defect` 验证接口。

关键类的 UML 类图、对象协作时序图与源码对应说明见 [UML 文档](course-project/docs/uml/README.md)，也可打开 [图片浏览版](course-project/docs/uml/index.html)。

项目的阶段报告见 [4.2 项目报告](course-project/docs/4.2项目报告.md)（[Word](course-project/docs/4.2项目报告.docx) / [PDF](course-project/docs/4.2项目报告.pdf)），报告末章记录用户借助 AI 推进实现、实验与文档工作的过程。
