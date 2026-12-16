------------------------------ MODULE GrantHintMC ------------------------------
(* Model values for GrantHint: replica r2's clock runs Ahead seconds ahead of r1's. *)
EXTENDS GrantHint
Skew1 == [r \in Replicas |-> IF r = "r1" THEN 0 ELSE 1]
Skew2 == [r \in Replicas |-> IF r = "r1" THEN 0 ELSE 2]
Sym == Permutations(Devices)
=============================================================================
