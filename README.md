# databricks-medallion-pipeline

## Objectif

Transformer 12,7 millions de courses de taxi brutes en indicateurs métier
fiables, sur Databricks, avec une architecture médaillon.

La contrainte que je me suis fixée : aucune donnée ne disparaît en silence. Les
lignes douteuses ne sont pas supprimées, elles partent dans une table de rejets
avec leur motif. Les totaux de chaque couche se réconcilient avec la
précédente. Et quand un indicateur est faussé par une anomalie de la source, il
est signalé comme tel au lieu d'être affiché brut.

## Architecture

```mermaid
flowchart LR
    SRC[(bronze_trips<br/>12 748 986 lignes)]
    SRC --> B["<b>bronze</b><br/>validation de la source"]
    B --> S["<b>silver</b><br/>types · noms · doublons<br/>règles qualité"]
    S --> ST[(silver_trips<br/>12 668 667)]
    S --> SR[(silver_rejects<br/>79 936)]
    ST --> G["<b>gold</b><br/>agrégats + KPI"]
    G --> G1[(par jour<br/>31)]
    G --> G2[(par zone H3<br/>1 558)]
    G --> G3[(par tranche<br/>24)]
    G1 --> D{{Tableau de bord AI/BI}}
    G2 --> D
    G3 --> D
```

Les trois couches sont des tables Delta dans Unity Catalog, enchaînées par un
Job Databricks. Le code s'exécute depuis un Git folder cloné sur ce dépôt, donc
le workspace n'en détient aucune copie et GitHub reste la seule source de
vérité.

## Chiffres clés

| | |
|---|---:|
| Lignes Bronze | 12 748 986 |
| Doublons exacts supprimés | 383 |
| Lignes écartées vers les rejets | 79 936 |
| Lignes Silver retenues | 12 668 667 |
| Revenus | 190 816 856,71 $ |
| Course moyenne | 15,06 $ |
| Durée moyenne | 13,32 min |
| Taux de pourboire (médiane quotidienne) | 20,06 % |
| Zones H3 actives | 1 558 |
| Durée d'une exécution complète du Job | 90,5 s |
| Temps de réponse d'un KPI en SQL | 1,2 à 1,4 s |

## Règles qualité

Les mesures portent sur 12 748 603 lignes, c'est-à-dire la Bronze moins les 383
doublons exacts, retirés avant les contrôles. Les pourcentages se rapportent à
cette base.

| Règle | Lignes rejetées | % |
|---|---:|---:|
| `distance_non_positive` : distance nulle, négative ou absente | 78 983 | 0,6195 % |
| `duree_non_positive` : arrivée antérieure ou égale au départ | 15 113 | 0,1185 % |
| `duree_trop_longue` : trajet de plus de 24 h | 79 | 0,0006 % |
| `hors_periode` : départ hors fenêtre, ou arrivée au-delà de la tolérance | 42 | 0,0003 % |
| **Total des lignes écartées** | **79 936** | **0,6270 %** |

Les motifs se cumulent, une même ligne pouvant en porter plusieurs. La somme
des effectifs (94 217) dépasse donc le total des lignes écartées.

Chaque ligne rejetée conserve ses motifs dans `_reject_reasons`
(`array<string>`) et l'horodatage de son aiguillage dans `_rejected_at`.
`silver_trips` et `silver_rejects` totalisent exactement la Bronze
dédoublonnée.

## Agrégats Gold

Trois axes de lecture, avec les mêmes KPI partout. Ils sont définis une seule
fois dans `src/gold/kpi.py`, pour que « course moyenne » ne change pas de sens
d'une table à l'autre.

| Table | Grain | Lignes |
|---|---|---:|
| `gold_courses_par_jour` | une journée | 31 |
| `gold_courses_par_zone` | une cellule H3 de départ (résolution 8, ~0,74 km²) | 1 558 |
| `gold_courses_par_tranche` | une heure de la journée, avec sa tranche | 24 |

Les trois totalisent chacune 12 668 667 courses, soit exactement le Silver.

La zone n'existe pas dans la source : les données portent des coordonnées, pas
d'identifiant de quartier. Je la dérive en cellules H3, ce qui évite de
dépendre d'un référentiel externe. Les 228 375 courses aux coordonnées
inexploitables, surtout des points à (0, 0), sont regroupées sous une zone
`NULL` au lieu d'être supprimées, pour que les totaux se réconcilient.

### KPI

| KPI | Définition |
|---|---|
| `courses` | nombre de courses |
| `revenus` | somme de `total_amount` |
| `course_moyenne` | revenu moyen par course |
| `taux_pourboire` | pourboires / montant de la course, cartes seules |
| `duree_moyenne_min` | durée moyenne en minutes |

Deux colonnes de service accompagnent le taux : `pourboires` et
`montant_carte`. Un ratio ne s'agrège pas, et la moyenne de deux taux
quotidiens n'est pas le taux de la période. Stocker ses composantes additives
permet de le recalculer exactement sur n'importe quelle sélection de lignes
Gold, sans revenir au Silver.

Le taux se limite aux paiements par carte parce qu'un pourboire en espèces
n'est jamais saisi. Les 4 775 497 courses réglées en espèces affichent toutes
`tip_amount = 0`, contre 2,99 $ en moyenne par carte. Calculé sur l'ensemble,
l'indicateur mesurerait le mode de paiement plutôt que la générosité.

### Un KPI en moins de 10 secondes

```sql
SELECT sum(courses)                          AS courses,
       round(sum(revenus), 2)                AS revenus,
       round(sum(revenus) / sum(courses), 2) AS course_moyenne
FROM gold_courses_par_jour;
```

1,43 s pour 12 668 667 courses, 190 816 856,71 $ et 15,06 $ par course.

La même question posée directement au Silver répond en 1,32 s. À ce volume,
Photon et les statistiques Delta rendent le balayage complet tout aussi rapide.
L'intérêt des tables Gold ici n'est donc pas la vitesse, mais la définition
unique des indicateurs et la stabilité du grain.

## Tableau de bord AI/BI

Six compteurs (les cinq KPI plus le nombre de courses par carte), l'évolution
quotidienne des courses et des revenus, la répartition par tranche horaire, la
durée moyenne heure par heure, et le classement des zones de départ.

![Indicateurs du tableau de bord](docs/dashboard-kpi.jpg)

![Courses et revenus par jour](docs/dashboard-quotidien.jpg)

![Repartition horaire et zones](docs/dashboard-repartition.jpg)

Le taux de pourboire affiché, 24,06 %, est faussé par un seul enregistrement du
18 janvier : une course à 22 $ assortie d'un pourboire de 3 950 588 $. Il porte
le taux de ce jour-là à 147 % et gonfle les revenus de 3,95 M$. Le tableau de
bord le signale par une annotation sur la courbe quotidienne et une réserve
dans l'en-tête, plutôt que d'afficher le chiffre sans mention.

## Job Databricks

Le Job `medallion-pipeline` enchaîne `bronze`, puis `silver`, puis `gold`,
chaque tâche dépendant de la précédente. Le catalogue et le schéma sont des
paramètres de Job, si bien que la même définition vise aussi bien un
environnement de test que la production.

| Tâche | Rôle | Durée |
|---|---|---:|
| `bronze` | contrôle que la table source est lisible et non vide | 27,1 s |
| `silver` | types, renommage, doublons, aiguillage des rejets | 32,8 s |
| `gold` | les trois agrégats, avec contrôle de réconciliation | 29,4 s |
| **Total** | | **90,5 s** |

La Bronze est alimentée en amont, donc la première tâche ne la réécrit pas :
elle la valide. Mieux vaut échouer là que s'interrompre au milieu des
transformations Silver. La tâche `gold` vérifie sa propre réconciliation et
échoue si un agrégat ne totalise pas le compte Silver.

Le Job se déclenche à la demande. Aucune planification n'est active par défaut,
pour ne pas consommer de compute sans décision explicite ; un déclencheur
`trigger.periodic` suffit à le rendre quotidien.

```bash
databricks jobs run-now <job_id>
```

## Difficultés rencontrées

**Spark local inutilisable.** Sur ma machine de développement, sous Windows,
tout job Spark local échoue faute de `winutils.exe` et `hadoop.dll`. Le piège,
c'est que `spark.range(1).collect()` passe quand même, parce qu'il ne touche
pas au disque. S'en servir comme test de bon fonctionnement donne une fausse
assurance. Les tests qui manipulent des données s'exécutent donc sur le
workspace via `databricks-connect`, et ceux qui ne le peuvent pas se *skippent*
au lieu d'échouer.

**Un conflit de dépendances qui cachait autre chose.** Un `ImportError` entre
numpy et pyarrow semblait appeler un pin de version. La vraie cause était
l'interpréteur : sous Python 3.11, `databricks-connect` se résout en 16.1, qui
épingle `numpy<2`, incompatible avec pyarrow récent. Sous Python 3.12, la
version 19.4 s'installe sans aucun pin. Il fallait corriger la version de
Python, pas les dépendances.

**Un `decimal` trop étroit fait échouer le pipeline.** `decimal(8,2)`
paraissait large pour une distance en miles, jusqu'à ce qu'une course affiche
15 420 004,5. En mode ANSI, un dépassement lève une erreur au lieu de produire
`NULL`. J'ai redimensionné les décimaux sur les valeurs réellement observées.

**Un ratio ne s'agrège pas.** Impossible de recalculer `taux_pourboire` depuis
les lignes Gold : la moyenne de deux taux quotidiens n'est pas le taux de la
période. J'ai dû stocker ses composantes additives, `pourboires` et
`montant_carte`, pour que le taux reste exact à n'importe quel grain. Vérifié à
0,2406 depuis le jour, la zone, l'heure et le Silver.

**Un artefact de collecte invisible dans le schéma.** Les pourboires en espèces
ne sont jamais saisis, soit 4 775 497 courses à `tip_amount = 0`. Un taux
calculé sur l'ensemble aurait mesuré le mode de paiement : environ 12 % au lieu
de 20 %.

**Pas d'identifiant de zone dans la source.** Le schéma de 2015 ne contient que
des coordonnées. J'ai dérivé les zones en cellules H3 de résolution 8, ce qui
évite de dépendre d'un référentiel géographique externe.

**Des widgets cassés qu'aucune API ne signale.** Deux compteurs du tableau de
bord affichaient « Unable to render visualization » alors que le déploiement
était accepté et que toutes les requêtes SQL passaient. En cause : leurs
mesures portaient exactement le nom d'une colonne du dataset (`Courses` et
`courses`). Il a fallu ouvrir la page dans un navigateur pour s'en rendre
compte. Un déploiement réussi ne prouve pas qu'une page s'affiche.

## Structure

- `src/bronze/read.py` : lecture d'une table Unity Catalog
- `src/silver/transform.py` : renommage, resserrement des types, doublons
- `src/silver/quality.py` : règles de rejet et aiguillage
- `src/silver/write.py` : écriture Delta
- `src/gold/kpi.py` : définition des KPI
- `src/gold/aggregate.py` : agrégats par jour, zone et tranche horaire
- `jobs/` : points d'entrée des trois tâches du Job
- `tests/` : tests locaux et tests exécutés sur le workspace

## Tests

```bash
DATABRICKS_TEST_TABLE=<catalog>.<schema>.<table> pytest tests
```

45 tests. Ceux qui interrogent un workspace ont besoin de `databricks-connect`
et d'une authentification configurée, sinon ils sont ignorés. Aucun test
n'écrit dans le workspace.
