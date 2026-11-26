-- Projection → niveau de la joueuse (Niveau 1 / 2 / 3) : la place sur le terrain 4-3-3 de
-- l'onglet Visualisation (vide = pas sur le terrain).
alter table projection_effectif add column if not exists niveau text;
