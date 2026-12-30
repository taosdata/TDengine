SELECT COUNT(*) FROM fq_sub.d0;
SELECT COUNT(*) FROM fq_super2.st_super;
SELECT COUNT(*) FROM (SELECT tbname FROM fq_super2.st_super GROUP BY tbname);
SELECT COUNT(*) FROM (SELECT gid FROM fq_super2.st_super GROUP BY gid);
SELECT COUNT(*) FROM (SELECT g FROM fq_sub.d0 GROUP BY g);
SELECT SUM(total_blocks) FROM information_schema.ins_table_fixed_distributed WHERE db_name = 'fq_sub' AND table_name = 'd0';
SELECT COUNT(*) FROM (SELECT _WSTART FROM fq_sub.d0 WHERE ts < 1736389600000 INTERVAL(7000a));
SELECT COUNT(*) FROM fq_sub.wins;
SELECT COUNT(*) FROM fq_super2.wins;
