# ops 7669 - Brazil's central bank: first fill and library page

**Status:** success  
**Duration:** 2632.2s  
**Finished:** 2026-12-13T02:37:14+00:00  

## Data

| failures | held | listed | packages | points |
|---|---|---|---|---|
|  | 1444 | 3577 | 4261 | 224584 |
| 1 |  |  |  |  |

## Log
## A. first fill

- `02:05:12` first run 709 s, error=None: {"engine": "justhodl-bcb-sgs", "version": "1.0.0", "listed": 3577, "held": 918, "read": 918, "failed": 56, "left": 2603, "chained": {"chained": true, "hop": 1, "parked": false}, "note": null, "left_s": 71}
- `02:05:12`   710 s: listed 3577, held 918, errors 56, lease 1797128382.4840655
- `02:18:03`  1481 s: listed 3577, held 1195, errors 109, lease 1797129137.887765
- `02:29:24`  2162 s: listed 3577, held 1444, errors 179, lease 1797129828.9799845
- `02:33:57` errors by kind: [('SGS 29033 sent something that is not a series', 1), ('SGS 29035 sent something that is not a series', 1), ('SGS 25143 sent something that is not a series', 1), ('SGS 5791 answered 503', 1), ('SGS 4642 answered 503', 1), ('SGS 4614 answered 503', 1), ('SGS 4151 sent something that is not a series', 1), ('SGS 27728 answered 503', 1), ('SGS 27709 sent something that is not a series', 1), ('SGS 27678 sent something that is not a series', 1), ('SGS 27671 answered 503', 1), ('SGS 27656 sent something that is not a series', 1)]
- `02:33:57` SGS 433                                                                 n None   None..None None 
- `02:33:57` SGS 189                                                                 n None   None..None None 
- `02:33:57` SGS 11     Taxa de juros - Selic                                        n None   None..None None SGS 11 answered 503 for 2020-01-01..2026-12-13
- `02:33:57` SGS 1      Taxa de câmbio - Livre - Dólar americano (venda) - diário    n None   None..None None SGS 1 answered 503 for 1990-01-01..1999-12-31
- `02:33:57` SGS 432    Taxa de juros - Meta Selic definida pelo Copom               n 10146  1999-03-05..2026-12-13 D 
- `02:33:57` SGS 4380                                                                n None   None..None None 
- `02:33:57` SGS 24364  Índice de Atividade Econômica do Banco Central (IBC-Br) - co n None   None..None None 
- `02:33:57` FAIL most listed series are held (1444 of 3577)
## B. provider series bcb

- `02:33:57` started provider series for bcb
- `02:34:27` bcb: status built series 1553 shards 2 note Banco Central do Brasil's time series system (SGS): every series its open data portal lists, whole history, read from api.bcb.gov.br. 1444 of 3577 listed codes held.
- `02:34:27` categories: [('Economia e Finanças', 646), ('Inclusão Financeira', 816), ('BCB/Dstat', 78), ('BCB/Depec', 10), ('BCB/Depef', 2), ('BCB/Demab', 1)]
- `02:34:27` OK   bcb built with 1553 series
## C. data library

- `02:37:14` library bcb entry: {"slug": "bcb", "name": "Banco Central do Brasil", "group": "central-banks", "api": "api.bcb.gov.br", "series": 1553, "datasets": 0, "symbols": 0, "series_in_datasets": null, "stored_series": null, "files": 22, "mb": 27.04, "freshest_h": 0.1, "level": "series", "n_categories": 6, "desks": []}
- `02:37:14` OK   library rebuilt
