-- S12 · lean commit, 4 files, one round trip
\set n random(:first, :last)
\set k random(1, 100000000)
select bench_append(:n, :k);
