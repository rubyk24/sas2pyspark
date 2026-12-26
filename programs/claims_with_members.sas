/* Joins claims to members and keeps what does not match.
   Watch out: claims without a member number match members without one. */
/* input claims: claim_id $6 key, member_id $4, paid 8 */
/* input members: member_id $4 key, state $2, birth_date date9. */

proc sort data=claims;  by member_id; run;
proc sort data=members; by member_id; run;

data matched no_member(keep=claim_id member_id paid) no_claims(keep=member_id state);
  merge claims(in=has_claim) members(in=has_member);
  by member_id;
  if has_claim and has_member then output matched;
  else if has_claim then output no_member;
  else output no_claims;
run;
