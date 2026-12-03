-- Médical → Mesures : taille (cm) et somme des plis cutanés (mm), à côté du poids et du
-- % de masse grasse.
alter table mesures_corporelles add column if not exists taille_cm numeric;
alter table mesures_corporelles add column if not exists somme_plis_mm numeric;
