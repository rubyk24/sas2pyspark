/* One address per member, and the ones that were dropped.
   Watch out: NODUPKEY keeps the first row in the order of the input, not a random one. */
/* input addresses: member_id $4, city $12, updated date9. */

proc sort data=addresses(where=(city ne '')) out=by_age;
  by member_id descending updated;
run;

proc sort data=by_age out=addresses_now nodupkey;
  by member_id;
run;

data dropped;
  set by_age;
  by member_id;
  if not first.member_id;
run;
