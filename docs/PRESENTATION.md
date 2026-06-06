# Script de présentation — Projet SPOTIFY

> Fil conducteur complet : ce que tu fais, ce que tu dis, dans l'ordre exact.
> Durée totale estimée : **15-17 minutes**

---

## AVANT DE PASSER — 10 minutes avant ton tour

Fais ça en silence pendant que d'autres passent.  
Ne commence **pas** ta présentation avant d'avoir terminé cette checklist.

### Terminal 1 — Vérifie que tout est Up

```powershell
cd C:\Users\Dell\Desktop\HETIC_COURS\MD4\data_pipeline_prod\cours_hetic
docker compose ps
```

Tu dois voir tous les services `Up`.  
Si un service est `Exit`, dis-le toi-même à voix haute plutôt que de te faire surprendre.

---

### Terminal 2 — Lance le simulateur

```powershell
$env:KAFKA_BOOTSTRAP="localhost:29092,localhost:29094,localhost:29096"
python -m src.p2p_simulator.simulator --peers 10 --rate 3 --mode late_events
```

Laisse ce terminal tourner. Il génère des events normaux ET des late events en continu.

---

### Terminal 3 — Lance le job Spark (prend 45-60 sec à démarrer)

```powershell
docker exec cours_hetic-spark-master-1 sh -c "/opt/spark/bin/spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,org.postgresql:postgresql:42.7.1 /opt/spark-jobs/streaming_trends_job.py"
```

Attends de voir `4 queries streaming actives` dans les logs avant de commencer.

---

### Ouvre ces 4 onglets dans le navigateur

| Onglet | URL | Service |
|--------|-----|---------|
| 1 | http://localhost:8080 | Airflow |
| 2 | http://localhost:8090 | Kafka UI |
| 3 | http://localhost:8888 | Spark UI |
| 4 | http://localhost:9001 | MinIO |

---

---

## PENDANT LA PRÉSENTATION

---

### BLOC 1 — Introduction `(1 min)` — oral, pas de screen

> "Notre projet simule une plateforme de streaming musical distribuée — un Spotify-like.
> L'idée centrale : des pairs P2P échangent des morceaux entre eux, et on traque tout ça en temps réel.
> La stack complète c'est Airflow pour le batch, Kafka comme bus de messages, Spark pour le streaming,
> PostgreSQL comme base de données principale, Redis pour le cache temps réel, et MinIO comme stockage
> objet type S3. On a travaillé en deux phases : Phase 1 batch avec Airflow, Phase 2 streaming avec
> Kafka et Spark."

---

### BLOC 2 — Stack opérationnelle `(1 min 30)` — terminal

Tape dans le terminal :

```powershell
docker compose ps
```

> "Voilà notre stack complète en production locale. On a 14 services Docker qui tournent ensemble :
> 3 brokers Kafka en mode KRaft — c'est le mode sans ZooKeeper, le mode moderne — un master Spark avec
> son worker, Airflow en mode CeleryExecutor avec webserver, scheduler et worker, PostgreSQL, Redis, et MinIO."

Pendant que c'est affiché, pointe les lignes :

> "Kafka-1, kafka-2, kafka-3 — c'est notre cluster de 3 brokers. La réplication factor est 3, donc
> même si un broker tombe, le cluster continue. Spark-master et spark-worker-1 pour le streaming.
> Et Airflow qui orchestrate le batch."

---

### BLOC 3 — Phase 1 : les DAGs Airflow `(2 min 30)` — onglet Airflow

Bascule sur l'onglet Airflow → **http://localhost:8080**  
Login : `admin` / `admin`

> "On arrive sur l'interface Airflow. On a 5 DAGs en production."

Montre la liste des DAGs :

> "Catalog ingestion — ça charge le catalogue musical depuis MinIO vers PostgreSQL.
> Streaming events — ça consomme Redis et charge les événements d'écoute.
> Aggregation — ça calcule les top tracks du jour.
> Recommendation — collaborative filtering simplifié.
> Et DLQ reprocessing — ça retraite les événements défectueux."

Clique sur `catalog_ingestion_pipeline` → onglet **Graph** :

> "Je prends ce DAG comme exemple. On voit les 5 tâches dans l'ordre : extract depuis MinIO,
> validate le schéma, transform pour normaliser les données, load dans PostgreSQL en upsert idempotent,
> et notify avec les stats. Le DAG est idempotent — on peut le relancer autant de fois qu'on veut,
> le résultat est le même."

Reviens à la liste des DAGs, ouvre un terminal et tape :

```powershell
docker exec cours_hetic-postgres-1 psql -U spotify -d spotify -c "SELECT COUNT(*) AS artistes FROM artists;"
docker exec cours_hetic-postgres-1 psql -U spotify -d spotify -c "SELECT COUNT(*) AS tracks FROM tracks;"
```

> "On a 45 artistes et 1314 tracks chargés dans PostgreSQL via le DAG."

---

### BLOC 4 — Phase 2 : le pipeline streaming `(3 min)` — Kafka UI + terminal

Bascule sur l'onglet Kafka UI → **http://localhost:8090**

Clique sur **Topics** dans le menu gauche :

> "On a 6 topics Kafka. Je vais sur `listening_events`."

Clique sur `listening_events` → onglet **Messages** :

> "On voit les messages qui arrivent en temps réel. Chaque message c'est un événement d'écoute :
> un user_id, un track_id, la durée, le pays, si l'écoute est complète ou non.
> Le simulateur tourne là en arrière-plan et publie à raison de 3 événements par seconde."

Clique sur `late_listening_events` :

> "Ce topic-ci, c'est mon implémentation. Ce sont les late events — les événements qui arrivent avec
> plus de 10 minutes de retard. Spark les détecte et les route ici au lieu de les ignorer silencieusement."

Ouvre un terminal et tape :

```powershell
docker exec cours_hetic-postgres-1 psql -U spotify -d spotify -c "SELECT window_start, track_id, stream_count, unique_listeners FROM realtime_top_tracks ORDER BY stream_count DESC LIMIT 5;"
```

> "Cette table `realtime_top_tracks` est mise à jour par Spark toutes les 10 secondes via une
> tumbling window de 5 minutes. On voit les tracks les plus écoutées en ce moment."

Puis :

```powershell
docker exec cours_hetic-redis-1 redis-cli -n 1 get genre_listeners:live
```

> "Et Redis contient le nombre d'auditeurs par genre en live — sliding window de 15 minutes, TTL 30 minutes."

---

### BLOC 5 — Ce que j'ai implémenté `(3 min)` — oral

> "Je vais vous expliquer précisément ce que j'ai fait sur les issues #14 et #15."

**Issue #14 :**

> "Le job Spark avait un simple sink console qui affichait les events bruts.
> J'ai remplacé ça par deux sinks de production.
> Premier sink : une tumbling window de 5 minutes qui agrège les streams par track
> et écrit dans PostgreSQL.
> Deuxième sink : une sliding window de 15 minutes avec un slide de 5 minutes
> qui calcule les auditeurs par genre et écrit dans Redis."

> "Il y avait deux bugs techniques à corriger pour que ça marche."

> "Le premier : les colonnes PostgreSQL comme `track_id` sont de type UUID.
> Le driver JDBC par défaut envoie les strings comme VARCHAR — PostgreSQL refuse le cast.
> La solution : l'option `stringtype=unspecified` dans la config JDBC.
> Ça dit au driver 'n'annonce pas le type, laisse PostgreSQL décider',
> et PostgreSQL cast automatiquement la string en UUID."

> "Le deuxième bug : le simulateur Python génère des timestamps ISO 8601 avec microsecondes
> et suffixe Z, par exemple `2026-06-04T17:34:15.837038Z`.
> Le parseur Java interne de Spark ne sait pas gérer ça.
> Solution : je tronque le timestamp aux 19 premiers caractères,
> ce qui donne `2026-06-04T17:34:15` — format standard que Spark parse sans problème."

**Issue #15 :**

> "J'ai ajouté le watermarking et la gestion des late events.
> Un watermark de 10 minutes dit à Spark : si un event arrive avec plus de 10 minutes de retard
> par rapport au dernier event reçu, les agrégations l'ignorent.
> Mais ignorer silencieusement, c'est perdre de la donnée.
> Alors avant de laisser passer les events dans le pipeline d'agrégation, je les partitionne :
> les events tardifs sont routés vers le topic Kafka `late_listening_events` pour être retraités
> plus tard par Airflow. Les events à temps continuent vers les agrégations."

---

### BLOC 6 — Problèmes rencontrés `(1 min 30)` — oral

> "On est honnêtes sur ce qui n'est pas parfait."

> "L'issue #16 — exactly-once semantics — n'est pas complète.
> Le problème concret : quand le job Spark redémarre après un crash, il rejoue les micro-batches
> depuis son checkpoint Kafka. Ça veut dire qu'il tente de réinsérer dans PostgreSQL des données
> qu'il avait déjà insérées. PostgreSQL lève une erreur de duplicate key sur la contrainte unique
> de `realtime_top_tracks`."

> "Le problème est identifié et localisé dans `spark_jobs/streaming_trends_job.py` autour de la
> ligne 260 : on utilise `mode='append'` en JDBC, ce qui fait un INSERT brut.
> La correction est de remplacer ça par un `INSERT ... ON CONFLICT (window_start, track_id)
> DO UPDATE SET stream_count = EXCLUDED.stream_count`.
> On a manqué de temps pour l'implémenter proprement, mais le bug est documenté et la solution est claire."

---

### BLOC 7 — Conclusion `(30 sec)` — oral

> "Pour résumer : Phase 1 complète avec 5 DAGs Airflow qui tournent en production.
> Phase 2 opérationnelle avec Kafka, Spark streaming, watermarking et routage des late events.
> Ce qui reste à faire : le fix exactly-once, le job d'enrichissement stream-stream,
> et le job de détection de fraude. Merci."

---

---

## RÉPONSES AUX QUESTIONS PIÈGES

Garde ça en tête. Pas besoin de lire — juste comprendre avant de passer.

---

**"C'est quoi le watermark ?"**

> "C'est un seuil de retard toléré. Avec watermark 10 minutes, si un événement arrive et que son
> timestamp est antérieur de plus de 10 minutes par rapport au dernier event reçu, Spark l'exclut
> des agrégations. Ça permet aussi à Spark de libérer la mémoire des fenêtres closes —
> sans ça, il garde tout en RAM indéfiniment."

---

**"Tumbling vs sliding window ?"**

> "Tumbling : des fenêtres disjointes qui ne se chevauchent pas. 0h-5min, puis 5min-10min, etc.
> Sliding : des fenêtres qui se chevauchent. 0h-15min, 5min-20min, 10min-25min.
> Le sliding donne une vue plus lissée mais coûte plus cher en calcul."

---

**"Pourquoi Kafka ET Redis ?"**

> "Redis c'est pour le pub/sub bas latence entre le simulateur et Airflow —
> les DAGs Phase 1 consomment Redis directement.
> Kafka c'est pour la durabilité et le replay — Spark peut relire depuis le début si nécessaire,
> et les partitions permettent de paralléliser le traitement."

---

**"C'est quoi foreachBatch ?"**

> "Spark Streaming reçoit les données en micro-batches. `foreachBatch` est un hook qui te donne
> chaque batch comme un DataFrame statique normal. Ça permet d'écrire vers des destinations que
> Spark ne supporte pas nativement en streaming, comme Redis ou un SQL personnalisé."

---

**"Vous avez fait quoi exactement vous par rapport à Wilson ?"**

> "Wilson a fait les issues #1 à #13. J'ai fait les issues #14 et #15 — les deux premières issues
> Spark de vraie production. Avant moi, le job Spark écrivait juste en console. J'ai remplacé ça
> par des sinks PostgreSQL et Redis avec les fenêtres temporelles, et ajouté la détection et le
> routage des late events."

---

**"C'est quoi exactly-once ?"**

> "C'est une garantie de traitement : chaque message est traité exactement une fois, ni zéro ni deux.
> En pratique c'est difficile à atteindre bout-en-bout. Côté Kafka : le producteur utilise
> `acks=all` et `enable.idempotence=True`. Côté Spark : on lit avec `isolation.level=read_committed`
> pour ne voir que les transactions committées. Le chaînon manquant chez nous c'est le sink
> PostgreSQL qui fait un INSERT au lieu d'un UPSERT."

---

*Bonne présentation.*
