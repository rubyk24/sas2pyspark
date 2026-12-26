/* Fills gaps in lab results with the last known value of the patient.
   Watch out: RETAIN carries values across patients unless the program resets them. */
/* input labs: patient_id $4, taken date9., result 8, unit $5 */

proc sort data=labs;
  by patient_id taken;
run;

data filled;
  set labs;
  by patient_id;
  length last_unit $5;
  retain last_result last_unit;
  if first.patient_id then do;
    last_result = .;
    last_unit = '';
  end;
  if result ne . then last_result = result;
  if unit ne '' then last_unit = unit;
  estimated = (result = . and last_result ne .);
run;
