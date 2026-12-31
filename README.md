
# 布鲁斯三层行情看板

代码fork自 https://github.com/BIGMONK/bruce-market-dashboard。  

原代码有很多数据项没有实现，我把网上视频内容整理出完整的文字版后，让ai改的。

原代码存在读取数据不一致的问题，所以重构代码将所有取数据的功能函数全部集中到一个单独模块文件里。


## 使用方法
安装好后，执行以下命令命令补历史数据：

python scripts\backfill.py --startday 2023-01-01 --with-slow --overwrite

每日执行16：00后执行以下命令生成今日数据：

python scripts\fetch_all.py


## 本地跑www服务

```bash
python -m http.server 8000   # 然后打开 http://localhost:8000
```




## 免责

按公开内容复刻的研究工具，指标口径与原博主并不完全一致，不构成任何投资建议。
