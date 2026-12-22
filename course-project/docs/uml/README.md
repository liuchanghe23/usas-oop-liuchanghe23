# 4.2 项目关键类 UML

根据当前源码绘制，代码基线为 `32e7da0`，整理日期为 2026-11-22。范围以课程新增的 `svc-defect-transfer` 为主，补充真实 T11 实验复用的 `svc-fault-scheduler`。所有类名对应代码；图中省略部分辅助字段、构造器和框架类型。

可直接打开 [浏览版](index.html)。SVG 适合在报告中放大，PNG 可插入 Word / PPT，PlantUML 源码可继续编辑。蓝色是普通类，绿色是 Java record；类图中的 Spring 注解用构造型文字标注。

## 图目录

| 图 | 说明 | 图片与源文件 |
| --- | --- | --- |
| 1. 关键服务协作 | 入口、模板、画像、匹配、规划和存储的主要关联 | [SVG](rendered/01_service_classes.svg) · [PNG](rendered/01_service_classes.png) · [源码](01_service_classes.puml) |
| 2. 系统画像与证据 | 组件、关系、事实、证据及其多重性 | [SVG](rendered/02_profile_and_evidence.svg) · [PNG](rendered/02_profile_and_evidence.png) · [源码](02_profile_and_evidence.puml) |
| 3. 匹配与三值逻辑 | 角色绑定、条件评估、规则选择及 TRUE / FALSE / UNKNOWN | [SVG](rendered/03_matching_and_logic.svg) · [PNG](rendered/03_matching_and_logic.png) · [源码](03_matching_and_logic.puml) |
| 4. 实验计划与约束 | 计划、参数、能力声明、负载、限制和阻塞原因 | [SVG](rendered/04_plan_and_constraints.svg) · [PNG](rendered/04_plan_and_constraints.png) · [源码](04_plan_and_constraints.puml) |
| 5. 故障调度 | 原平台故障执行、状态查询、清理与 TTL 协作 | [SVG](rendered/05_fault_scheduler_classes.svg) · [PNG](rendered/05_fault_scheduler_classes.png) · [源码](05_fault_scheduler_classes.puml) |
| 6. 静态流程时序 | 从模板和画像输入到匹配与审核计划的对象交互 | [SVG](rendered/06_static_flow_sequence.svg) · [PNG](rendered/06_static_flow_sequence.png) · [源码](06_static_flow_sequence.puml) |

## 1. 关键服务协作

![关键服务类图](rendered/01_service_classes.png)

`TransferController` 接收 HTTP 请求并委托相应服务；`MatchingService` 负责枚举角色并组织条件判定，`PredicateEvaluator` 负责计算单项规则；`PlanningService` 将选定的匹配绑定转成参数、负载和观察规则。`SnapshotStore` 封装文件读写与内容冲突检查。

总览只画主要关联。以下是新增服务中自有类的完整字段依赖，省略 `ObjectMapper` 等第三方类型；表内的字段名与代码一致。

| 持有者 | 构造器注入的字段 → 类型 |
| --- | --- |
| `TransferController` | `templates` → TemplateService；`profiles` → ProfileService；`matching` → MatchingService；`planning` → PlanningService；`registry` → RuleRegistry；`store` → SnapshotStore；`sources` → SourceHintService |
| `TemplateService` | `store` → SnapshotStore |
| `ProfileService` | `store` → SnapshotStore |
| `SourceHintService` | `profiles` → ProfileService |
| `MatchingService` | `templates` → TemplateService；`profiles` → ProfileService；`evaluator` → PredicateEvaluator；`registry` → RuleRegistry；`store` → SnapshotStore |
| `PlanningService` | `matches` → MatchingService；`profiles` → ProfileService；`evaluator` → PredicateEvaluator；`store` → SnapshotStore |

源码：[TransferController](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/web/TransferController.java)、[MatchingService](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/matching/MatchingService.java)、[PlanningService](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/planning/PlanningService.java)、[SnapshotStore](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/store/SnapshotStore.java)。

## 2. 系统画像与证据

![系统画像类图](rendered/02_profile_and_evidence.png)

`Profile` 为画像增加编号和创建时间；`ProfileInput` 保存画像正文。`Entity` 表示一个服务或组件，`Edge` 表示组件间的方向关系，`Fact` 是具体事实，`Evidence` 记录事实来源与适用范围。

`Edge.from/to`、`Fact.evidenceIds` 是字符串 ID，因此画为带说明的虚线逻辑引用，不能当作 Java 对象字段。实线表示对象字段引用。多重性 `0..64`、`0..1024`、`0..2048` 来自输入的 `@Size` 上限；反向的 `0..*` 不承诺对象被单一父对象独占。证据 ID 必须在同一画像中存在，由 `ProfileService` 校验。

源码：[领域类型 Model.java](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/domain/Model.java)、[ProfileService](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/profile/ProfileService.java)。

## 3. 角色匹配与三值判定

![匹配与三值逻辑类图](rendered/03_matching_and_logic.png)

`Match` 保存某一模板版本与画像的匹配结果；一个匹配可有多个 `Binding`。每个绑定通过 `roles` 将模板角色映射到组件 ID，再用 `Condition` 保存每项条件和对应的 `Assessment`。

`Assessment` 同时包含真值、证据引用、缺失项和原因；`Truth` 将三值布尔运算集中到 `all/any/not`，避免缺证据时被误判为 FALSE。`RuleRegistry` 按模板编号、版本和摘要选择 JSON 规则，`PredicateEvaluator` 递归处理白名单操作。图中下划线方法为静态方法。

例如 T11 的角色绑定可以是 `producer→checkout`、`broker→kafka`、`downstream→accounting`；它们是数据映射，不是三个 Java 继承子类。角色名称与目标名称的映射由输入和匹配产生。

源码：[PredicateEvaluator](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/matching/PredicateEvaluator.java)、[RuleRegistry](../../platform/svc-defect-transfer/src/main/java/com/chaosblade/transfer/matching/RuleRegistry.java)、[规则文件](../../platform/svc-defect-transfer/src/main/resources/operational-specs.json)。

## 4. 实验计划与约束

![实验计划类图](rendered/04_plan_and_constraints.png)

`PlanRequest` 指定 `matchId` 与 `bindingIndex`，并提供能力声明、负载和执行限制；`PlanningService` 结合画像计算参数、核对证据与能力，生成 `Plan`。

`Parameter` 保留数值、单位、证据和计算依据；`Blocker` 解释计划为什么不可执行；`Observation` 描述需要观察什么。`Workload`、`Limits` 和 `Catalog` 同时被请求与计划引用，体现多个对象协作承载一项完整业务。

当前 `Plan` 的 `executionEnabled` 固定为 false，`conclusion` 是带 `NOT_EVALUATED` 前缀的字符串。`Observation` 是规则，尚不是实际采集结果；图中的 4 个观察维度用于 T03、T10、T11、T12、T13 的审核计划。`blockers` 至少有一项，因为始终加入执行适配器未实现的说明。

## 5. 实际复用的故障调度类

![故障调度类图](rendered/05_fault_scheduler_classes.png)

原平台 `FaultsController` 委托 `FaultsService` 执行故障。后者使用 `SpecNormalizer` 整理配置，使用 `ChaosBladeApi` 创建、查询、删除资源，使用 `FaultRedisRepo` 保存故障信息，并交给 `ThreadPoolTaskScheduler` 执行超时清理。

`ChaosBladeApi.create()` 内部通过 kubectl 子进程创建资源；查询与删除使用 KubernetesClient。这里没有画 `PlanningService→FaultsService`，因为当前新增服务没有这条调用。已完成的 T11 真实诊断由 Python 脚本经 HTTP 调用调度器，见 [T11 实验记录](../T11首次真实实验记录.md)。

源码：[FaultsService](../../platform/svc-fault-scheduler/src/main/java/com/chaosblade/svc/faultscheduler/service/FaultsService.java)、[ChaosBladeApi](../../platform/svc-fault-scheduler/src/main/java/com/chaosblade/svc/faultscheduler/api/ChaosBladeApi.java)、[FaultRedisRepo](../../platform/svc-fault-scheduler/src/main/java/com/chaosblade/svc/faultscheduler/repository/FaultRedisRepo.java)。

## 6. 静态流程时序

![静态流程时序图](rendered/06_static_flow_sequence.png)

这张图适合说明“类之间如何通过方法调用完成业务”。匹配时先读取模板与画像、选择规则，再组织条件判断；规划时读取匹配与画像，计算参数并保存结果。图中显示的主流程省略 HTTP JSON 封装、输入异常和辅助条件检查；最终只返回审核计划。

## 面向对象设计讲解要点

| 要点 | 对应实现 | 答辩时可以怎样解释 |
| --- | --- | --- |
| 职责分配 | TemplateService / ProfileService / MatchingService / PlanningService | 模板解析、画像校验、匹配组织、计划编译分别由不同对象负责 |
| 封装 | SnapshotStore 的 private 路径计算及 public 读写方法 | 文件布局、内容冲突与写入策略集中在存储对象内部 |
| 对象关联与协作 | 构造器注入的服务字段；Plan 引用 Workload / Limits / Catalog | 将需要协作的对象作为成员，通过方法交互完成任务 |
| 值的建模 | Evidence / Fact / Assessment / Parameter 等 record | 把相关数据组织成具名类型，而不是在多个方法间传散乱的 Map |
| 行为集中 | Truth.all/any/not 与 Assessment.combine | 真值和评估结果的组合规则放在相应类型中，便于复用 |
| 数据驱动扩展 | RuleRegistry + operational-specs.json | 部分匹配规则可通过数据增加；规划分支和取线索逻辑仍需改代码 |

这些类主要通过关联协作，没有为了图面加入继承层次。当前没有 `ProfileAdapter`、`FaultExecutor` 或 `EvidenceCollector` 这类已实现的策略接口；不能将方案文档中的扩展设想说成已具备的多态能力。现有 `Problem extends RuntimeException` 是异常体系中的实际继承，本组图聚焦业务核心，未展开异常层次。

Java record 的分量对应 private final 字段，自动生成访问器、构造器以及 equals/hashCode/toString；集合内容仍可能可变。持久化层禁止覆盖已存在的快照，不等于所有内存对象都已深层不可变。

## 设计文档名与实际类型的对应

| 原设计概念 | 当前代码 | 当前边界 |
| --- | --- | --- |
| DefectTemplate | Model.Template | 原始 YAML 与 JsonNode 文档，含版本和摘要 |
| SystemProfile | Model.Profile + Model.ProfileInput | 分开保存元数据与正文 |
| MatchResult | Model.Match + Binding + Condition + Assessment | 解释角色绑定和逐项判断 |
| ExperimentPlan / FaultScenario | Model.Plan | 审核用抽象计划，服务内还不能执行 |
| OperationalSpec | operational-specs.json + RuleRegistry | 当前没有同名 Java 领域类 |
| VerificationConclusion | Plan.conclusion 字符串；独立实验 summary.json | 当前没有已实现的同名结论类 |
| ExperimentRun | 独立脚本和运行文件 | 当前没有服务内的运行对象或 runs 接口 |

上述 record 与枚举都是 `Model` 的静态嵌套类型。为便于阅读，类图省略 `Model.` 前缀；`Model` 本身是仅用于组织类型的 final 容器，没有可实例化的业务对象。

## 重新生成图片

图片已生成，可以直接使用。修改同目录 `.puml` 后，在课程仓库根目录执行：

```powershell
.\course-project\docs\uml\render.ps1
```

脚本默认使用本机忽略目录中的 `course-project/.local/uml-tools/plantuml-1.2025.2.jar`，也可用 `-PlantUmlJar <路径>` 和 `-Java <java 可执行文件>` 指定工具。使用 PlantUML 1.2025.2，源码编码为 UTF-8，字体为 Microsoft YaHei。Windows 上本次使用 PlantUML 自带的 Graphviz 完成渲染；其他平台需可用的 Graphviz 与中文字体。

脚本先检查语法，再生成 SVG / PNG。本次已检查图中类型与成员名称、SVG 可解析性、PNG 文件头和图片版面；本次只新增文档与图片，不修改业务代码。
