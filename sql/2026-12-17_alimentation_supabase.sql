-- 2026-12-17_alimentation_supabase.sql
-- Tables de match / GPS alimentées chaque nuit depuis la plateforme (alimentation_supabase.py).
-- À exécuter une fois dans Supabase → SQL Editor. Additif : aucune colonne supprimée.

-- Matchs : clé « AAAA-MM-JJ|U19 », sources, empreinte du contenu (écriture incrémentale)
alter table matchs
    add column if not exists cle               text,
    add column if not exists saison            text,
    add column if not exists a_sportscode      boolean default false,
    add column if not exists a_bepro           boolean default false,
    add column if not exists a_gps             boolean default false,
    add column if not exists source_collectif  text,
    add column if not exists source_individuel text,
    add column if not exists empreinte         text,
    add column if not exists maj_le            timestamptz default now();
create unique index if not exists matchs_cle_idx on matchs (cle);

alter table entrainements
    add column if not exists cle       text,
    add column if not exists empreinte text;
create unique index if not exists entrainements_cle_idx on entrainements (cle);

-- Joueuses = noms officiels de l'Effectif
create unique index if not exists joueuses_nom_complet_idx on joueuses (nom_complet);

-- Lignes d'équipe / adversaire du codage (sans « Action ») désormais gardées aussi
alter table evenements_match alter column action drop not null;
create index if not exists evenements_match_match_id_idx on evenements_match (match_id);

-- Événements Bepro (un instant = une ligne ; corrections d'attribution appliquées)
create table if not exists evenements_bepro (
    id                bigint generated always as identity primary key,
    match_id          uuid references matchs (id) on delete cascade,
    joueuse_id        uuid references joueuses (id),
    equipe            text,
    joueuse_bepro     text,      -- nom tel qu'exporté par Bepro
    joueuse_attribuee text,      -- nom après correction (Gestion → Import)
    maillot           text,
    periode           text,
    temps_ms          bigint,
    evenements        jsonb,     -- [{event_name, property}, …]
    x real, y real, to_x real, to_y real,   -- repère des rapports : x 0-100, y 0-68
    created_at        timestamptz default now()
);
create index if not exists evenements_bepro_match_id_idx on evenements_bepro (match_id);
create index if not exists evenements_bepro_joueuse_id_idx on evenements_bepro (joueuse_id);
alter table evenements_bepro enable row level security;   -- accès par la clé service_role seulement

create index if not exists sessions_gps_match_id_idx on sessions_gps (match_id);
create index if not exists sessions_gps_entrainement_id_idx on sessions_gps (entrainement_id);
create index if not exists zones_vitesse_gps_session_idx on zones_vitesse_gps (session_gps_id);

-- Unicité (joueuse, match, séance, capteur) de l'ancien script retirée : une joueuse peut avoir
-- deux lignes GPS pour une même séance (deux fichiers), comme dans l'app.
do $$
declare c record;
begin
    for c in select conname from pg_constraint
             where conrelid = 'sessions_gps'::regclass and contype = 'u' loop
        execute format('alter table sessions_gps drop constraint %I', c.conname);
    end loop;
    for c in select indexname from pg_indexes
             where tablename = 'sessions_gps' and indexdef ilike 'create unique index%'
               and indexname not like '%pkey' loop
        execute format('drop index if exists %I', c.indexname);
    end loop;
end $$;
