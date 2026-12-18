# 12 RCA baselines

Choose a method for configuration, dataset-specific adaptations and commands. The reference column points to the method repository or library. The next column links to the implementation used as the basis for the adapter, before [local changes](../BASELINES.md). The RM-TT ports of DiagFusion, DyCause and Nezha are simplified.

| Method | Reference code | Adapter source base | Entry point | Settings |
|---|---|---|---|---|
| [BARO](baro/) | [BARO](https://github.com/phamquiluan/baro) | [baro](https://github.com/phamquiluan/baro/tree/e35f4ec1095e5cac891d52de9ad18a5b32a37ec8) | [run.py](baro/run.py) | [config.json](baro/config.json) |
| [CauseLens](causelens/) | [CauseLens](https://github.com/IntelligentDDS/CauseLens) | [CauseLens](https://github.com/IntelligentDDS/CauseLens/tree/f4664a2cdd3f14a5c82826d9c2cc6cf14985d9da) | [run.py](causelens/run.py) | [config.json](causelens/config.json) |
| [CIRCA](circa/) | [CIRCA](https://github.com/NetManAIOps/CIRCA) | [RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/circa.py) | [run.py](circa/run.py) | [config.json](circa/config.json) |
| [DiagFusion](diagfusion/) | [DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion) | [DiagFusion](https://github.com/AIOps-Lab-NKU/DiagFusion/tree/9ec3f73ad3de15cb7bbd51d02fde90af0af26514) | [run.py](diagfusion/run.py) | [config.json](diagfusion/config.json) |
| [DyCause](dycause/) | [DyCause](https://github.com/PanYicheng/dycause_rca) | [DyCause](https://github.com/PanYicheng/dycause_rca/tree/b3f0f688432bdfac07369f37297b631486abedc0) | [run.py](dycause/run.py) | [config.json](dycause/config.json) |
| [E-Diagnosis](e_diagnosis/) | [PyRCA](https://github.com/salesforce/PyRCA) | [RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/__init__.py) | [run.py](e_diagnosis/run.py) | [config.json](e_diagnosis/config.json) |
| [Eadro](eadro/) | [Eadro](https://github.com/BEbillionaireUSD/Eadro) | [Eadro](https://github.com/BEbillionaireUSD/Eadro/tree/82ff9c9a7a58a9cd2b713aa78754a73c543a15db) | [run.py](eadro/run.py) | [config.json](eadro/config.json) |
| [LagRCA](lagrca/) | [LagRCA](https://github.com/kjhjk566/LagRCA) | [LagRCA](https://github.com/kjhjk566/LagRCA/tree/27ba909210b722813e5febc4135585cef3f5911c) | [run.py](lagrca/run.py) | [config.json](lagrca/config.json) |
| [MicroRank](microrank/) | [MicroRank](https://github.com/IntelligentDDS/MicroRank) | [RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/microrank.py) | [run.py](microrank/run.py) | [config.json](microrank/config.json) |
| [Nezha](nezha/) | [Nezha](https://github.com/IntelligentDDS/Nezha) | [Nezha](https://github.com/IntelligentDDS/Nezha/tree/d8140101fdb4e7dfb60d3ef9f64706f382b68470) | [run.py](nezha/run.py) | [config.json](nezha/config.json) |
| [RCD](rcd/) | [RCD](https://github.com/azamikram/rcd) | [RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/rcd.py) | [run.py](rcd/run.py) | [config.json](rcd/config.json) |
| [TraceRCA](tracerca/) | [TraceRCA](https://github.com/NetManAIOps/TraceRCA) | [RCAEval](https://github.com/phamquiluan/RCAEval/blob/5e96b700445bfb5c599e505ecf37d53bf847bbeb/RCAEval/e2e/tracerca.py) | [run.py](tracerca/run.py) | [config.json](tracerca/config.json) |
