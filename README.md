# databricks-medallion-pipeline

Pipeline médaillon sur Databricks : lecture Bronze, puis normalisation Silver
(types, noms de colonnes, doublons) avec aiguillage des lignes aberrantes vers
une table de rejets plutôt que leur suppression.

## Point de contrôle qualité

Mesuré sur 12 748 603 lignes — le Bronze (12 748 986) moins 383 doublons
exacts, retirés avant les contrôles. Les pourcentages se rapportent à cette
base.

| Règle | Lignes rejetées | % |
|---|---:|---:|
| `distance_non_positive` — distance nulle, négative ou absente | 78 983 | 0,6195 % |
| `duree_non_positive` — arrivée antérieure ou égale au départ | 15 113 | 0,1185 % |
| `duree_trop_longue` — trajet de plus de 24 h | 79 | 0,0006 % |
| `hors_periode` — départ hors fenêtre, ou arrivée au-delà de la tolérance | 42 | 0,0003 % |
| **Total des lignes écartées** | **79 936** | **0,6270 %** |

Les motifs se cumulent : une même ligne peut en porter plusieurs, d'où une
somme des effectifs (94 217) supérieure au total des lignes écartées. Le reste,
12 668 667 lignes, alimente la table Silver.

À titre de repère, les 383 doublons représentent 0,0030 % du Bronze.

## Structure

- `src/bronze/read.py` — lecture d'une table (Unity Catalog)
- `src/silver/transform.py` — renommage, resserrement des types, doublons
- `src/silver/quality.py` — règles de rejet et aiguillage
- `src/silver/write.py` — écriture Delta
- `tests/` — tests locaux et tests exécutés sur le workspace

## Tests

```bash
DATABRICKS_TEST_TABLE=<catalog>.<schema>.<table> pytest tests
```

Les tests qui interrogent un workspace requièrent `databricks-connect` et une
authentification configurée ; ils sont ignorés sinon. Aucun test n'écrit dans
le workspace.
