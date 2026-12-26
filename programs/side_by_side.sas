/* Visits and prescriptions of the same member, next to each other.
   Watch out: with several rows on both sides, MERGE does not make every combination, as a join does.
   It walks through both lists together and repeats the last row of the shorter one. */
/* input visits: member_id $4, visit_date date9., clinic $6 */
/* input drugs: member_id $4, drug $8, days 8 */

proc sort data=visits; by member_id visit_date; run;
proc sort data=drugs;  by member_id drug; run;

data side_by_side;
  merge visits(in=v) drugs(in=d);
  by member_id;
  both = v and d;
run;
