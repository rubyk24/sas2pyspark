/* Every claim next to the total of its member.
   Watch out: other databases refuse this query. SAS puts the total back on every row ("remerging"). */
/* input claims: claim_id $6 key, member_id $4, paid 8 */

proc sql;
  create table shares as
  select claim_id, member_id, paid,
         sum(paid) as member_total,
         paid / calculated member_total as share
  from claims
  group by member_id
  having paid = max(paid) or calculated member_total > 1000;
quit;
