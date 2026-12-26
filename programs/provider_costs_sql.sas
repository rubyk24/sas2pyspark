/* PROC SQL with an outer join, a group and a condition on the group.
   Watch out: in SAS a missing number passes `paid < 5000`, and empty keys match each other. */
/* input claims: claim_id $6 key, provider $4, paid 8, code $3 */
/* input providers: provider $4 key, name $12, area $2 */

proc sql;
  create table provider_costs as
  select c.provider,
         coalesce(p.name, 'unknown') as name,
         count(*) as claims,
         count(distinct c.code) as codes,
         sum(c.paid) as paid,
         avg(c.paid) as average,
         max(c.paid) - min(c.paid) as spread
  from claims c left join providers p on c.provider = p.provider
  where c.paid < 5000
  group by c.provider, p.name
  having count(*) > 1
  order by paid desc, provider;

  create table areas as
  select distinct area, case when area in ('A1', 'B1') then 'north' when area = '' then 'none' else 'south' end as region
  from providers;
quit;
