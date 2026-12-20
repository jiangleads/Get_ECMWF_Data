# EC-
下载ECMWF数据的脚本 并行版
为了适应Python2没有queue模块的尴尬
获取系统时间，下载当前时间3个月之前的EC数据

<!-- local-audit:2026-12-20:start -->

## 仓库说明与审计记录

### 用途

历史 ECMWF/ERA5 与 FNL 数据检索、检查和 GRIB 重命名脚本合集。

### 主要入口

- `地面场_era5_cds.py`、`eriscripts2.py`、`fnl_download.py`、`rename_era5_grib.py`。
- 不同入口分别需要 `cdsapi`、旧 `ecmwfapi` 或 ecCodes；账号配置不应写入代码，服务可用性本次未验证。

### 已核对的范围

- 基准提交：`2e8e114fc363`。Python 3.12 语法 5 个文件；Pyflakes 4 个文件。
- 执行的是只读静态检查，不是集成测试；未执行此仓库的脚本、联网下载或科研计算。

### 发现与限制

**已确认**
- `fnl_download.py`：'gbk' codec can't decode byte 0xa7 in position 1275: illegal multibyte sequence。

### 建议的下一步

先分开 Python 2 遗留入口和当前入口，修复 FNL 脚本的编码问题；以单日、单变量检验积累量和 GRIB 元数据。

<!-- local-audit:2026-12-20:end -->
