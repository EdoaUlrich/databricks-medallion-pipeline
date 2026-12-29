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

## Agrégats Gold

Trois axes de lecture, les mêmes KPI partout — définis une seule fois dans
`src/gold/kpi.py`, pour que « course moyenne » ne change pas de sens d'une
table à l'autre.

| Table | Grain | Lignes |
|---|---|---:|
| `gold_courses_par_jour` | une journée | 31 |
| `gold_courses_par_zone` | une cellule H3 de départ (résolution 8, ~0,74 km²) | 1 558 |
| `gold_courses_par_tranche` | une heure de la journée, avec sa tranche | 24 |

Les trois totalisent chacune 12 668 667 courses, soit exactement le Silver.

La zone n'existe pas dans la source — les données portent des coordonnées, pas
d'identifiant de quartier. Elle est dérivée en cellules H3, ce qui évite tout
référentiel externe. Les 228 375 courses aux coordonnées inexploitables
(essentiellement des points à (0, 0)) sont regroupées sous une zone `NULL`
plutôt que supprimées, afin que les totaux se réconcilient.

### KPI

| KPI | Définition |
|---|---|
| `courses` | nombre de courses |
| `revenus` | somme de `total_amount` |
| `course_moyenne` | revenu moyen par course |
| `taux_pourboire` | pourboires / montant de la course, **cartes seules** |
| `duree_moyenne_min` | durée moyenne en minutes |

Deux colonnes de service accompagnent le taux : `pourboires` et `montant_carte`.
Un ratio ne s'agrège pas — la moyenne de deux taux quotidiens n'est pas le taux
de la période. Stocker ses composantes additives permet de le recalculer
exactement sur n'importe quelle sélection de lignes Gold, sans revenir au
Silver.

`taux_pourboire` se limite aux paiements par carte parce qu'un pourboire en
espèces n'est jamais saisi : les 4 775 497 courses réglées en espèces affichent
toutes `tip_amount = 0`, contre 2,99 $ en moyenne par carte. Calculé sur
l'ensemble, l'indicateur mesurerait le mode de paiement plutôt que la
générosité. Le dénominateur reste lisible grâce à `courses_carte`, exposé à
côté.

### Point de contrôle : un KPI en moins de 10 secondes

```sql
SELECT sum(courses)                         AS courses,
       round(sum(revenus), 2)               AS revenus,
       round(sum(revenus) / sum(courses), 2) AS course_moyenne
FROM gold_courses_par_jour;
```

**1,43 s** — 12 668 667 courses, 190 816 856,71 $, 15,06 $ par course.

À noter : la même question posée directement au Silver répond en **1,32 s**. À
ce volume, Photon et les statistiques Delta rendent le balayage complet tout
aussi rapide ; l'intérêt des tables Gold ici n'est pas la vitesse mais la
définition unique des indicateurs et la stabilité du grain.

## Tableau de bord AI/BI

Un tableau de bord Databricks AI/BI lit directement les tables Gold : six
compteurs (les cinq KPI plus le nombre de courses par carte), l'évolution
quotidienne des courses et des revenus, la répartition par tranche horaire, la
durée moyenne heure par heure, et le classement des zones de départ.

![Indicateurs du tableau de bord](docs/dashboard-kpi.jpg)

![Courses et revenus par jour](docs/dashboard-quotidien.jpg)

![Repartition horaire et zones](docs/dashboard-repartition.jpg)

Point notable : le taux de pourboire affiché est **faussé par un unique
enregistrement** du 18 janvier (course à 22 $, pourboire à 3 950 588 $), qui
porte le taux global à 24,06 % contre 20,06 % en médiane quotidienne, et gonfle
les revenus de 3,95 M$. Le tableau de bord le signale explicitement, par une
annotation sur la courbe quotidienne et une réserve dans l'en-tête, plutôt que
de présenter un chiffre trompeur. Les règles de rejet actuelles portent sur la
distance, la durée et la période — pas sur les montants.

## Job Databricks

Les trois couches sont enchaînées dans un Job `medallion-pipeline` : `bronze`
puis `silver` puis `gold`, chaque tâche dépendant de la précédente. Le
catalogue et le schéma sont des **paramètres de Job**, de sorte que la même
définition vise indifféremment un environnement de test ou de production.

| Tâche | Rôle | Durée |
|---|---|---:|
| `bronze` | contrôle que la table source est lisible et non vide | 26,9 s |
| `silver` | types, renommage, doublons, aiguillage des rejets | 35,6 s |
| `gold` | les trois agrégats, avec contrôle de réconciliation | 32,5 s |
| **Total** | | **96,2 s** |

Exécution complète réussie : 12 748 986 lignes lues, 12 668 667 retenues,
79 936 écartées, et les trois agrégats réconciliés à 12 668 667 courses chacun.

La Bronze étant alimentée en amont, la première tâche ne la réécrit pas : elle
la valide. Faire échouer la chaîne dès cette étape vaut mieux que de la voir
s'interrompre au milieu des transformations Silver.

Le Job se déclenche à la demande. Pour une exécution quotidienne, il suffit
d'ajouter un déclencheur `trigger.periodic` ; aucune planification n'est active
par défaut, afin de ne pas consommer de compute sans décision explicite.

```bash
databricks jobs run-now <job_id>
```

## Structure

- `src/bronze/read.py` — lecture d'une table (Unity Catalog)
- `src/silver/transform.py` — renommage, resserrement des types, doublons
- `src/silver/quality.py` — règles de rejet et aiguillage
- `src/silver/write.py` — écriture Delta
- `src/gold/kpi.py` — définition des KPI
- `src/gold/aggregate.py` — agrégats par jour, zone et tranche horaire
- `jobs/` — points d'entrée des trois tâches du Job
- `tests/` — tests locaux et tests exécutés sur le workspace

## Tests

```bash
DATABRICKS_TEST_TABLE=<catalog>.<schema>.<table> pytest tests
```

Les tests qui interrogent un workspace requièrent `databricks-connect` et une
authentification configurée ; ils sont ignorés sinon. Aucun test n'écrit dans
le workspace.
