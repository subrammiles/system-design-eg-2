// PaymentIntent state machine (pure). Every status change in the API goes through `canMove`,
// and is applied with a conditional UPDATE ... WHERE status = <from>, so two concurrent
// requests can't both move the same intent.
//
//   requires_payment_method --confirm--> processing --approved, auto capture--> succeeded
//            ^                               |  \--approved, manual capture--> requires_capture --capture--> succeeded
//            |                               |                                        \--cancel--> canceled
//            +----------- declined ----------+
//   processing stays put while the outcome is UNKNOWN (bank timed out); the reconciler resolves it.
export const TRANSITIONS = {
  requires_payment_method: ['processing', 'canceled'],
  processing: ['succeeded', 'requires_capture', 'requires_payment_method'],
  requires_capture: ['succeeded', 'canceled'],
  succeeded: [],
  canceled: [],
};

export const canMove = (from, to) => (TRANSITIONS[from] ?? []).includes(to);
