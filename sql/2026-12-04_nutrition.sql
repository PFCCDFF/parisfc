-- Médical → 🥗 Nutrition (nutrition_utils.py) : reprise du classeur « Suivi nutrition.xlsx »
-- du médecin. Additif uniquement : trois nouvelles tables, rien de modifié ailleurs.
-- Le poids vient de mesures_corporelles (Médical → Mesures).

-- Paramètres réglés par le médecin (valeurs par défaut dans nutrition_utils.PARAMETRES /
-- TYPES_JOUR : une ligne n'existe que pour une valeur modifiée).
create table if not exists nutrition_parametres (
    cle         text        primary key,
    valeur      numeric     not null,
    modifie_par text,
    updated_at  timestamptz not null default now()
);

-- Réglages individuels et prescriptions du médecin (une ligne par joueuse).
create table if not exists nutrition_joueuse (
    joueuse      text        primary key,
    glucides_gkg numeric,                         -- remplace la cible du type de jour
    proteines_gkg numeric,                        -- remplace la valeur des paramètres
    creatine     boolean     not null default false,
    cafeine      boolean     not null default false,
    commentaire  text,
    modifie_par  text,
    updated_at   timestamptz not null default now()
);

-- Pesées avant / après match (une ligne par joueuse et par date).
create table if not exists nutrition_pesees (
    joueuse     text        not null,
    date        date        not null,
    poids_avant numeric,
    poids_apres numeric,
    saisi_par   text,
    updated_at  timestamptz not null default now(),
    primary key (joueuse, date)
);
create index if not exists nutrition_pesees_date_idx on nutrition_pesees (date);

-- L'app écrit avec la clé service_role (RLS contourné) : RLS activé sans policy publique.
alter table nutrition_parametres enable row level security;
alter table nutrition_joueuse    enable row level security;
alter table nutrition_pesees     enable row level security;
