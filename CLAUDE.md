# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Vue d'ensemble

App Streamlit pour le centre de formation féminin du Paris FC (suivi GPS, tagging vidéo tactique, médical, présence, recrutement). Tout est en français — noms de variables, textes UI, noms de colonnes, messages de commit — garder le code cohérent avec ça. Le code est concentré dans un seul gros fichier applicatif, avec quelques scripts satellites indépendants qui tournent hors de l'app (cron/systemd) et écrivent dans Supabase.

- `paris_football_club.py` — l'app Streamlit complète (~15 200 lignes, ~236 fonctions) : UI, parsing des exports (GPS, tactique, référentiels Excel), sync Google Drive, génération de rapports (HTML/PNG/Excel).
- `parsing_utils.py` — logique de parsing partagée, utilisée par `sync_drive_to_supabase.py` (copie parallèle de fonctions équivalentes dans `paris_football_club.py`, voir piège #2 ci-dessous).
- `drive_utils.py` — helpers Drive minimalistes utilisés uniquement par `sync_drive_to_supabase.py` (pas par l'app) ; inclut un fetch incrémental via `data/supabase_sync_state.json` (ne retélécharge que les fichiers modifiés depuis le dernier run, via `last_modifiedTime`).
- `sync_drive_to_supabase.py` — job autonome (lancé par un timer systemd sur le VPS), sans lien d'exécution avec l'app Streamlit. Télécharge les nouveaux CSV Drive et upsert dans Supabase.
- `backfill_joueuse_tags.py` — script ponctuel de backfill (voir piège #7).
- `gps_compilation.py` — compile les CSV GPS locaux (`data/gps`, `data/gps_match`, formats 2025-26 et 2026-27) en table joueuse × session (6 plages de vitesse, accél./décél., dédoublonnage, contrôles qualité) ; sans dépendance Streamlit. Export CSV/Excel vers le dossier Drive `DRIVE_COMPILATION_GPS_FOLDER_ID`.
- `charge_entrainement.py` — calculs et UI du suivi de charge (% référence match, ACWR EWMA, microcycle), affiché dans Entraînement → ⚖️ Charge vs match via `render_laboratoire_charge()`.
- `bepro_utils.py` — lecture des exports Bepro « JSON des Raw Event » (zip déposé dans `data/bepro` via Gestion → Import, ou sync Drive si `DRIVE_BEPRO_FOLDER_ID` est renseigné) : coordonnées ramenées au repère des rapports, correspondance des noms, stats individuelles. Quand tous les matchs sélectionnés ont un export Bepro, le rapport de match individuel prend ses stats techniques et sa heatmap dans Bepro (score, poste et GPS restent Sportscode/GPS) ; catégorie via `bepro_categorie` (Challenge Espoirs = U23, Bepro nommant l'équipe « U19 ») ; matchs codés des deux côtés : flux choisi par volet (collectif / individuel) dans Gestion → Import → « Source des données » (`data/sources_matchs.json`, `source_match`, `_bepro_individuel` ; défaut collectif = analyste, individuel = Bepro) ; les matchs Bepro sans Sportscode alimentent aussi le rapport collectif (`compute_bepro_collective_report` : possessions reconstituées, valeurs adverses « — » quand l'export ne suit que le Paris FC) ; sans dépendance Streamlit (`tests/test_bepro_utils.py`).
- `trombi_utils.py` — lecture du trombinoscope Excel de la saison (photos « dans la cellule » + noms en zones de texte), déposé via Gestion → Import : enregistre `data/trombi_joueuses.json` + `data/photos_trombi/`. Complète le référentiel « Noms Prénoms » (`build_referentiel_players`) et sert de source photo prioritaire dans `find_photo_for_player` (après le mapping manuel) ; sans dépendance Streamlit (`tests/test_trombi_utils.py`).
- `effectif_utils.py` — **Effectif** (Gestion → 👥 Effectif, `render_effectif`) : la liste des joueuses qui fait foi, `data/effectif.json` (nom officiel, statut au club / partie + date de départ, autres orthographes rattachées, noms ignorés). Créé au premier affichage depuis `joueuses_saison`, les parties et les alias existants. Fiches (ddn, latéralité, postes) toujours dans `data/fiches_joueuses.json` sous le nom officiel ; les départs sont recopiés dans `player_settings.json["parties"]` (`enregistrer_effectif`). « Noms à rattacher » = noms des données (matchs, GPS, évaluations, tables Supabase) non reconnus. Toutes les pages en dépendent : `canon_joueuse` ramène chaque nom des données (pfc_kpi/GPS au chargement dans `main()`/`script_streamlit`, tables Supabase dans leurs loaders, évaluations) à `normalize_name_raw(nom officiel)` ; `liste_effectif(noms_donnees)` fournit les menus (au club, tout l'effectif pour une saison passée) ; requêtes Supabase par joueuse via `.in_("joueuse", orthographes_supabase(...))`. Un nom non rattaché n'apparaît dans aucun menu. Les anciens réglages masquées/alias et la liste Excel de la Présence ont été retirés ; `player_settings.json` ne sert plus qu'à `parties` (recopié depuis l'Effectif) ; sans dépendance Streamlit (`tests/test_effectif_utils.py`).
- `kine_utils.py` — séances de **kiné / réathlétisation** (table Supabase `seances_kine`, cf. `sql/2026-11-12_seances_kine.sql` ; colonnes renommées le 03/12/2026 comme `staff_actions` de l'app d'Emma : `praticien`, `action`, `resume`, `statut` = disponibilité lendemain, cf. `sql/2026-12-03_seances_kine_noms_emma.sql`) : saisies dans Médical → Calendrier (clic sur une date, professionnel « Kiné » → trame de l'onglet « Saisie Séances » du classeur « Suivi kiné 26-27 U19N.xlsx », `_kine_champs`), cumulées dans Médical → Bilan (synthèse équipe, schéma corporel via `zone_corps`, `render_kine_joueuse`), import du classeur sous le calendrier (`render_kine_import`) ; lecture du classeur pour l'import (`lire_classeur`), `empreinte` unique anti-doublon (réimport sans doublon), statut équipe / résumé joueuse ; sans dépendance Streamlit (`tests/test_kine_utils.py`).
- `nutrition_utils.py` — **Nutrition** (Médical → 🥗 Nutrition, `render_nutrition`) : reprise du classeur « Suivi nutrition.xlsx » du médecin, confronté aux consensus UEFA 2021 (Collins, BJSM 2021;55:416–442) et CIO 2018 compléments (Maughan, BJSM 2018;52:439–455). Besoins quotidiens (glucides selon le type de journée, fourchettes UEFA, 6 g/kg du classeur = entraînement standard ; protéines, portions, énergie glucides+protéines), plan de jour de match, pesées avant/après (perte, %, boisson). Poids = dernière pesée de `mesures_corporelles`, âge = fiches. Créatine/caféine **seulement sur prescription du médecin** (avertissement < 18 ans, UEFA juniors). Tout le staff voit ; paramètres, réglages individuels et prescriptions = médecin. Tables `nutrition_parametres` / `nutrition_joueuse` / `nutrition_pesees` (`sql/2026-12-04_nutrition.sql`) ; sans dépendance Streamlit (`tests/test_nutrition_utils.py`).
- `projection_utils.py` — rubrique **Projection** (admin + staff) : effectif prévisionnel de la saison prochaine (table Supabase `projection_effectif`, clé unique saison + joueuse, cf. `sql/2026-11-26_projection_effectif.sql`). `render_projection` liste l'Effectif (statut « À définir » par défaut) + les recrues saisies, catégorie d'âge la saison projetée (U19 = 19 ans au plus dans l'année de fin de saison), synthèse par ligne et alerte « Reste » hors âge U19 (onglet Gestion) ; onglet Visualisation (`render_projection_terrain`) : terrain 4-3-3 pointe basse en paysage (composant HTML : plein écran + export PNG via html2canvas), un terrain par équipe (U19 / U23 / D1 / toutes ; colonne `equipe`) et 4 tris (`TRIS` : niveau 1 → 3 ou 3 → 1, âge dans un sens ou dans l'autre), jusqu'à 5 vignettes par poste (`TERRAIN_433`) — seules les vignettes occupées sont affichées, centrées sur le poste —, joueuses placées dès qu'une équipe ou un niveau 1/2/3 leur est attribué (colonnes `niveau`, `equipe`, `contrat` = Contrat pro / Convention / Non conventionnée : `sql/2026-11-26_projection_niveau.sql`, `sql/2026-12-03_projection_equipe_contrat.sql`), vignette d'autant plus foncée que la joueuse est âgée (`teinte`) ; sans dépendance Streamlit (`tests/test_projection_utils.py`).
- `gardiennes_utils.py` — Matchs → Performance Individuelle, fenêtre **🧤 Gardienne** (`render_gardienne`, affichée à la place du radar quand la joueuse choisie a pour poste 1 « Gardienne de But » ; les gardiennes de l'Effectif sont ajoutées au menu même sans Sportscode, `liste_gardiennes`) : indicateurs tirés des exports Bepro de la saison (`_gk_matchs_bepro`) — « Saves » (Catches / Parries), « Goals Conceded », « Aerial Control », « Defensive Line Supports », passes (distance, zone et couloir d'arrivée, receveuse = « Passes Received » suivant), possessions lancées par la gardienne suivies jusqu'à la perte / 15 s (part atteignant le tiers médian / le dernier tiers). Tirs cadrés subis = arrêts + buts (Bepro n'exporte pas les tirs adverses). Charge : sRPE = RPE × durée médiane GPS de l'équipe ce jour-là (pas de GPS gardienne), monotonie de Foster par bloc de 7 jours. Pas de bien-être (aucun questionnaire dans l'app) ; sans dépendance Streamlit (`tests/test_gardiennes_utils.py`).
- `medical_utils.py` — **dossier médical** (Médical → 🗂️ Dossier, `render_dossier_medical`) et accès à la rubrique Médical (`niveau_acces`, d'après la colonne « Permissions » du fichier des profils : `all` ou `medical` = médecin, tout ; `kine` = kiné, séances kiné + dossier en lecture ; autres profils staff = 🩺 État de l'effectif + Mesures seulement). Pathologies (table `pathologies`, `sql/2026-12-03_dossier_medical.sql`) auxquelles se rattachent les consultations (`visites_medicales.pathologie_id`) ; consultation enrichie (`consultation_champs` / `enregistrer_consultation`, aussi dans la fenêtre du calendrier) : côté, conclusion = état (`ETATS` : Off, Soins kiné, Réathlé, Terrain aménagé, Terrain), délai → `date_retour_prevue`, conduite à tenir, poids (reporté dans `mesures_corporelles`). Antécédents (`antecedents_joueuse`) = saisis à la main (table `antecedents`, `sql/2026-12-03_antecedents.sql` : médical / chirurgical / traumatique, pertinence majeure / modérée / mineure) + pathologies de nature « Traumatique » (lues, pas recopiées). Examens prescrits en consultation (table `examens`, statut À prescrire → Ordonnance remise → RDV pris → Résultats à récupérer → Résultats reçus) ; RDV complémentaire avec heure (`rdv_heure`) et lieu, 📌 sur le calendrier, listés dans 🩺 État de l'effectif (`rdv_a_venir` : joueuse, date, heure seulement pour le staff — le spécialiste peut révéler la pathologie), `sql/2026-12-03_examens_rdv.sql`. Kiné (`sql/2026-12-03_kine_axes_alerte.sql`) : axes de rééducation cochés par séance (`AXES_REEDUCATION`, sinon déduits du type de séance via `ACTION_VERS_AXE`, synthèse `resume_axes` dans le Dossier), pathologie du dossier, alerte au médecin (`alerte_medecin` + `question_medecin`, bandeau `render_alertes_kine` en tête de Médical pour le médecin jusqu'à `alerte_traitee`). Disponibilités (`disponibilites`, `render_disponibilites` en tête de 🩺 État de l'effectif) : Disponible / Aménagée / Indisponible d'après la dernière conclusion du médecin, sauf séance kiné de moins de 14 jours « Indisponible » / « À réévaluer » plus récente ; `projection_disponibilites` = évolution semaine par semaine sur 3 mois (retour prévu + marge réglable, 14 j par défaut). Résumé staff (`resume_staff`, `render_etat_effectif`) sans aucun texte libre ; pas d'IA (données de santé) ; sans dépendance Streamlit (`tests/test_medical_utils.py`).
- `suivi_gps.py` + `suivi_emma/` — onglets Séance / Semaine / Période de la rubrique Monitoring (choix Vue individuelle / Vue équipe), portés depuis les vues U19 de l'app d'Emma (`emma-debaud/paris-fc-charge`, version du 14/10/2026). `suivi_emma/` = ses modules graphiques recopiés (imports adaptés, template Plotly appliqué figure par figure au lieu d'un défaut global, carte de charge en `st.dataframe` au lieu d'AG Grid) ; `suivi_gps.py` = adaptateur GPS locaux (séances + matchs) → son contrat de colonnes, et corps des onglets. Liste des joueuses = Gestion → Effectif (`liste_effectif`). Pas de mi-temps ni de séances D1 (absentes des CSV locaux).
- **Recrutement** (page du menu, admin/staff ; `render_recrutement` dans `paris_football_club.py`) — joueuses suivies : fiche (boîte de dialogue) + matchs codés sous Sportscode (CSV avec seulement les lignes de la joueuse, temps de jeu saisi) → rapport individuel `build_tactical_report_html` (`temps_saisi`, `match_info["equipe"]`, `radar_note`). Radar : percentiles parmi les matchs des joueuses du centre de la même famille de poste (`FAMILLES_POSTE`, poste 1 des fiches). Stockage `data/recrutement/` (`joueuses.json`, `csv/rec_*.csv`, `photos/`), exclu du cache Parquet et de la recherche de GPS match.
- `maj_quotidienne.py` — mise à jour nocturne des données (même travail que Gestion → « Mettre à jour la base » : syncs Drive → `data/` puis suppression du cache Parquet), lancée chaque nuit à 4 h UTC sur le serveur par `.github/workflows/maj_quotidienne.yml` (SSH, mêmes secrets que le déploiement), qui redémarre ensuite le service ; lançable à la main depuis l'onglet Actions de GitHub.
- `sql/` — migrations SQL appliquées manuellement sur Supabase (pas d'outil de migration).

### Repères dans `paris_football_club.py`

Le fichier n'a pas d'autre structure que des bannières `# ===` — s'appuyer dessus pour naviguer plutôt que de lire de haut en bas. Grandes zones, dans l'ordre :

- **Config & cache Parquet** (`data/_cache_*.parquet` + `_cache_meta.json`) — évite de reparser toutes les sources à chaque session ; invalidé quand une source est plus récente que le cache.
- **Normalisation des noms** (`nettoyer_nom_joueuse`, `map_player_name`, `build_referentiel_players`, fuzzy matching via `difflib`) — une même joueuse est orthographiée différemment selon la source (exports match, GPS, noms de fichiers Drive, formulaires d'évaluation). Le référentiel canonique est l'Excel `Noms Prénoms Paris FC.xlsx` ; `data/gps_name_map.json` et `data/photo_mapping.json` contiennent les correspondances manuelles quand le fuzzy matching échoue — à modifier si les données d'une nouvelle joueuse n'apparaissent pas.
- **Sync Google Drive** (`authenticate_google_drive`, `download_google_drive`, `sync_gps_from_drive_autonomous`, `sync_gps_match_from_drive`, `sync_photos_from_drive`, `sync_logos_from_drive`) — tourne une fois par session (`_run_initial_sync`), puis en tâche de fond (`_bg_sync`) via un thread qui signale sa fin par fichier (`data/_sync_completed_signal.txt`) car il n'a pas de `ScriptRunContext` pour écrire dans `st.session_state`.
- **Calcul des stats/KPI** (`create_data`, `players_*`, `create_kpis`, `create_metrics`, `create_poste`) et radars via `mplsoccer`.
- **Analyse GPS** — parsing export capteur GF1, agrégation de charge hebdomadaire, ACWR, résumés GPS par match.
- **Rapports tactiques/vidéo** — parsing des exports Sportscode (fichiers `PFC_VS_...`) en rapports individuels et collectifs (`compute_tactical_stats`, `compute_collective_report`, `build_collective_report_html`, `build_tactical_report_html`), heatmaps de terrain.
- **Évaluations** — exports Microsoft Forms post-match via `load_evaluations`/`render_evaluation_page`.
- **Auth & permissions** (`load_permissions`, `check_permission`, `get_user_role`, profils dans l'app) — voir piège #9.
- **`script_streamlit()`** — sidebar (logo, profil, saison, déconnexion) et routage. Navigation par l'**accueil circulaire** (`_render_accueil`, liste `RUBRIQUES_ACCUEIL` : petits boutons disposés en cercle autour du logo, description en bulle au survol ; grille 3 colonnes sous 700 px de large) : rubrique ouverte dans `st.session_state["pfc_rubrique"]` (None = accueil), bouton « ← Accueil » en haut de chaque rubrique. Matchs / Entraînement / Monitoring / Objectifs / Bilan = l'ancienne page Performance, `render_performance_page(..., rubrique=...)` n'exécute que le bloc de la rubrique choisie. Tuiles visibles par tous ; celles réservées à un autre rôle sont grisées, non cliquables.
- **`main()`** — point d'entrée : config page + CSS, login, sync, `collect_data()`, puis `script_streamlit()`.

## Commandes

```bash
# Lancer l'app en local
streamlit run paris_football_club.py

# Installer les dépendances
pip install -r requirements.txt

# Lancer les tests (unittest, pas pytest)
python3 -m unittest discover -s tests -v

# Lancer un seul test
python3 -m unittest tests.test_row_labels.TestRowLabels.test_pfc_est_exclu

# Lancer le sync manuel Drive -> Supabase (nécessite .env, voir piège #6)
python3 sync_drive_to_supabase.py
```

Pas de linter/formatter configuré dans ce repo (pas de `ruff`, etc.) — ne pas en supposer la présence.

## Déploiement

- Remote GitHub : `PFCCDFF/parisfc`. Déploiement automatique via `.github/workflows/deploy.yml` : **tout push sur `main` déclenche une action SSH** qui fait `cd /opt/parisfc && git pull && systemctl restart parisfc` sur le VPS — un push n'est donc pas une étape neutre, c'est un déploiement en prod immédiat.
- Secrets GitHub Actions requis sur le repo : `SSH_HOST`, `SSH_USER`, `SSH_PRIVATE_KEY`.
- Plusieurs clones locaux du même repo existent chez différents contributeurs (même remote `PFCCDFF/parisfc`) — toujours passer par `git pull`/`git push`, ne jamais copier des fichiers d'un clone à l'autre.
- Ne pas confondre avec **paris-fc-charge**, une application différente (autre remote GitHub, autre codebase/architecture views+utils) qui partage juste le même pattern de déploiement.
- Sur le VPS, trois services Streamlit distincts tournent (`parisfc.service`, `apl.service`, `portal.service`) — l'app de ce repo correspond à `parisfc.service` (`/opt/parisfc`, port 8501, servi derrière nginx sur `/cdff/`).

## Architecture — pièges connus

### 1. Deux pipelines de données parallèles et déconnectés

- L'app Streamlit lit les données GPS et tactiques directement depuis des **CSV locaux dans `data/`**, synchronisés depuis Drive au démarrage de session par `_run_initial_sync()` (`download_google_drive()`, `sync_gps_from_drive_autonomous()`, `sync_gps_match_from_drive()`, `sync_photos_from_drive()`).
- `sync_drive_to_supabase.py` est un script **séparé, jamais appelé par l'app**, qui écrit vers Supabase : tables `evenements_match`, `sessions_gps`, `matchs`, `joueuses`, `capteurs_gps`, `zones_vitesse_gps`, `evenement_tags`.
- L'app Streamlit ne lit **jamais** ces tables. Elle interroge seulement `mesures_corporelles`, `objectifs_evaluations`, `objectifs_joueuse`, `presence_entrainement`, `talent_rdv`, `visites_medicales` (fonctionnalités médical/objectifs/présence/recrutement, pas GPS/tactique).
- Conséquence : modifier `evenements_match` ou `sessions_gps` côté Supabase n'a **aucun effet visible** dans l'UI. Les rapports tactiques et GPS affichés viennent uniquement des CSV locaux dans `data/`.
- Trajectoire visée à terme : que `parsing_utils.py` devienne la source unique de parsing pour l'app Streamlit et pour `sync_drive_to_supabase.py`, et que l'app finisse par lire Supabase plutôt que les fichiers locaux. Les deux chemins coexistent pour l'instant (voir piège #2).

### 2. Logique de parsing dupliquée entre les deux fichiers

`is_tactical_file`, `parse_tactical_filename`, `normalize_str`, `nettoyer_nom_joueuse`, etc. existent en **deux copies quasi identiques** — une dans `paris_football_club.py`, une dans `parsing_utils.py`. `paris_football_club.py` n'importe pas `parsing_utils.py` : elles peuvent diverger silencieusement si un correctif n'est appliqué que d'un côté. Avant de corriger un bug de parsing de nom de fichier ou de CSV tactique, vérifier et corriger **les deux implémentations**.

### 3. `data/` n'est jamais commit, et n'a pas de sync Drive automatique complet

- `.gitignore` exclut tout `data/`. Un checkout frais n'a pas ce dossier : l'app le peuple au premier "Mettre à jour la base" (bouton admin) via Drive.
- `DRIVE_TACTICAL_FOLDER_ID` est vide (`paris_football_club.py`, const en tête de fichier) : contrairement au GPS et aux photos, les fichiers tactiques **n'ont pas** de sync Drive automatique intégrée à l'app — ils doivent être présents dans `data/` (ou `data/tactical`) par un autre moyen (dépôt manuel, ou le job `sync_drive_to_supabase.py` qui, lui, télécharge depuis Drive mais écrit vers Supabase, pas vers le dossier local que l'app lit).

### 4. Colonne "Action" optionnelle dans les CSV tactiques

Un match tagué uniquement collectivement (pas de tag individuel par joueuse) n'a pas de colonne `Action` dans son export Sportscode. `load_tactical_files()` l'ajoute artificiellement (`NaN`) pour ne pas exclure le fichier entier — ne pas réintroduire `Action` comme colonne obligatoire de validation.

### 5. Dédoublonnage des fichiers tactiques par (date, journée, adversaire)

`load_tactical_files()` dédoublonne par clé `(date, journee, adv_norm)` et garde le fichier le plus récent (`mtime`). Motif : un renommage de catégorie sur Drive (ex. `U19` → `U19F`) laisse l'ancien fichier orphelin en local sans le supprimer ; sans ce dédoublonnage les stats d'un même match se comptent en double.

Exception (même règle dans `collect_data` pour les KPI) : un export **collectif** (lignes PFC / adversaire, sans `Action`) + un export **individuel** (actions des joueuses, sans ligne PFC) du même match sont réunis (`import_csv.paire_complementaire` / `fusionner_sportscode`, `Instance number` du collectif décalés de 1 000 000 pour ne pas rattacher les actions des joueuses aux lignes PFC). L'Import les enregistre sous `…_collectif.csv` / `…_individuel.csv` (même clé de match).

### 6. Deux mécanismes de secrets indépendants

- L'app Streamlit lit `st.secrets` (`.streamlit/secrets.toml`, gitignored) : `SUPABASE_URL`, `SUPABASE_SERVICE_KEY`, et un bloc `[GOOGLE_SERVICE_ACCOUNT_JSON]` (JSON du compte de service Drive).
- `sync_drive_to_supabase.py` et `backfill_joueuse_tags.py` lisent un **`.env` séparé** (python-dotenv) : `SUPABASE_URL`, `SUPABASE_SERVICE_KEY` (clé `service_role`, jamais la clé `anon`), plus `credentials.json` (fichier de compte de service, chemin via `drive_utils.CREDENTIALS_PATH`) pour l'accès Drive.
- Les deux fichiers doivent être renseignés indépendamment en local ; `get_supabase_client()` (côté app) retourne `None` silencieusement si `st.secrets` n'est pas configuré, plutôt que de lever une exception.

### 7. Pagination PostgREST à 1000 lignes

PostgREST (Supabase) plafonne les réponses à 1000 lignes par défaut. `backfill_joueuse_tags.py` pagine explicitement par blocs de 1000 (`_fetch_evenements_a_backfiller`) — tout nouveau script lisant une table Supabase potentiellement volumineuse doit faire pareil, sinon le reste est silencieusement ignoré.

### 8. Thread-safety matplotlib

`MPL_LOCK` (RLock global, tête de fichier) sérialise tout accès à `pyplot`. Deux sessions Streamlit concurrentes appelant `plt.subplots()`/`plt.close()` en parallèle sans ce lock ont causé des crashs SIGSEGV/ABRT ("malloc(): unsorted double linked list corrupted"). Toute nouvelle fonction de rendu graphique doit passer par le décorateur `@_mpl_safe` ou acquérir `MPL_LOCK` explicitement.

### 9. Profils d'accès gérés dans l'app (table `profils_acces`)

Les profils sont gérés dans Gestion → 🔐 Profils & permissions (`render_profils_acces`, `acces_utils.py`, `sql/2026-12-03_profils_acces.sql`) : `{profil, mdp_hash, role, permissions[], joueuse, actif, doit_changer_mdp}`. Mots de passe hachés (PBKDF2-SHA256, sel aléatoire) : un admin ne peut que les réinitialiser (mot de passe généré, affiché une fois, à changer à la connexion suivante) ; chacun change le sien dans la barre latérale (`formulaire_changer_mdp`). `load_permissions()` renvoie la même structure qu'avant (`{profil: {"password_hash", "permissions", "player", "role"}}`) ; la connexion vérifie le hachage. Transition : tant que la table est vide, l'ancien fichier Excel du Drive `Classeurs permissions streamlit.xlsx` (mots de passe en clair) est lu par `load_permissions_excel` ; le bouton « Reprendre les profils du Drive » les recopie (mots de passe hachés, toujours valables), après quoi le fichier n'est plus utilisé. Trois rôles : `ROLE_ADMIN` / `ROLE_STAFF` / `ROLE_JOUEUSE` (ce dernier scopé à une seule joueuse via `joueuse`) ; droits complémentaires `all` (= Admin), `update_data`, `medical`, `kine` (`acces_utils.DROITS`). Le profil « Staff Pro » est reconnu par son nom. Un profil désactivé ou supprimé est déconnecté au rerun suivant ; le dernier admin actif ne peut être ni rétrogradé, ni désactivé, ni supprimé.

## Tests

- `unittest` (pas pytest). Fichiers `tests/test_*.py`, chaque fichier bricole `sys.path` en tête pour importer les modules racine directement.
- Nécessite un environnement Python avec les dépendances de `requirements.txt` installées (le Python système n'a pas pandas etc. — utiliser un venv).
