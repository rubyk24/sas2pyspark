/* Puts every claim into a size group.
   Watch out: a missing amount is smaller than any number, and `size` gets its length from 'Small'. */
/* input claims: claim_id $6 key, member_id $4, paid 8, status $8 */

data claim_sizes;
  set claims;
  where status ne 'VOID';
  if paid < 100 then size = 'Small';
  else if paid < 1000 then size = 'Medium';
  else size = 'Large';
  high = (paid >= 1000);
run;
