import * as restate from "@restatedev/restate-sdk";
import { z } from "zod";

// ----------------------------------------------------------------------------
//  Types
// ----------------------------------------------------------------------------

const Mode = z.enum(["sync", "async"]);
type Mode = z.infer<typeof Mode>;

const Transaction = z.object({
  id: z.string(),
  amount: z.number(),
  sourceAccount: z.string(),
  destinationAccount: z.string(),
  mode: Mode,
});
type Transaction = z.infer<typeof Transaction>;

const TransactionResult = z.object({
  success: z.boolean(),
  error: z.string().optional(),
});
type TransactionResult = z.infer<typeof TransactionResult>;

const AccountReservationResult = z.object({
  success: z.boolean(),
  error: z.string().optional(),
});
type AccountReservationResult = z.infer<typeof AccountReservationResult>;

const TransactionRecordingResult = z.object({
  success: z.boolean(),
  error: z.string().optional(),
});
type TransactionRecordingResult = z.infer<typeof TransactionRecordingResult>;

// ----------------------------------------------------------------------------
//  Step
// ----------------------------------------------------------------------------

type Step<I> = {
  input: I,
  syncUrl: string,
  asyncSendTopic: string,
  asyncReceiveTopic: string,
}

// ----------------------------------------------------------------------------
//  Transaction Processing Workflow
// ----------------------------------------------------------------------------

const txnProcessor = restate.workflow({
  name: "txnProcessor",
  handlers: {
    run: restate.createWorkflowHandler(
      { input: restate.serde.schema(Transaction), output: restate.serde.schema(TransactionResult) },

      async (ctx: restate.WorkflowContext, txn) => {
        
        // reserve amount from source account
        const reserveSourceAccountStep = {
          input: { accountId: txn.sourceAccount, amount: txn.amount },
          syncUrl: "https://accounts/reserve",
          asyncSendTopic: "accounts-reserve",
          asyncReceiveTopic: "accounts-response",
        };
        const accountsResult = await runStep(ctx, reserveSourceAccountStep, txn.mode);

        // post transactions step
        const postTransactionStep = {
          input: { transaction: txn },
          syncUrl: "https://transactions/post",
          asyncSendTopic: "transactions-post",
          asyncReceiveTopic: "transactions-response",
        };
        const transactionsResult = await runStep(ctx, postTransactionStep, txn.mode);
        
        return { success: true };
      },
    ),
    
    accountReservationCallback: restate.createWorkflowSharedHandler(
      { input: restate.serde.schema(AccountReservationResult), output: restate.serde.empty },
      async (ctx: restate.WorkflowSharedContext, result) => {
        await ctx.promise("accounts-response").resolve(result);
      },
    ),

    transactionRecordingCallback: restate.createWorkflowSharedHandler(
      { input: restate.serde.schema(TransactionRecordingResult), output: restate.serde.empty },
      async (ctx: restate.WorkflowSharedContext, result) => {
        await ctx.promise("transactions-response").resolve(result);
      },
    ),
  },
});

async function runStep<I, O>(ctx: restate.WorkflowContext, step: Step<I>, mode: Mode): Promise<O> {
  const { input, syncUrl, asyncSendTopic, asyncReceiveTopic } = step;
  if (mode === "sync") {
    return await ctx.run("Call " + syncUrl, async () => {
      const response = await fetch(syncUrl, {
        method: "POST",
        body: JSON.stringify(input),
      });
      return response.json() as O;
    });
  }
  if (mode === "async") {
    // send the event
    await ctx.run("Send event to topic " + asyncSendTopic, async () => {
      console.log("Sending event to topic " + asyncSendTopic + ": " + JSON.stringify(input));
    });
    // await the response
    const response = await ctx.promise<O>(asyncReceiveTopic);
    return response as O;
  }
  throw new Error("Invalid step mode: " + mode);
}



restate.serve({
  services: [txnProcessor],
  port: 9080,
});
