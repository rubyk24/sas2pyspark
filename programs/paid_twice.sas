/* Compares each paid claim with the paid claim before it.
   Watch out: LAG inside an IF remembers the last time this line ran, not the row before. */
/* input claims: member_id $4, claim_no 8, status $6, paid 8 */

proc sort data=claims;
  by member_id claim_no;
run;

data paid_twice;
  set claims;
  by member_id;
  if status = 'PAID' then do;
    before = lag(paid);
    twice = (paid = before and not first.member_id);
  end;
run;
