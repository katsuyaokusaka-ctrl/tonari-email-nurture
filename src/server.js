// TONARI. API Server
import express from "express";
import cors from "cors";
import dotenv from "dotenv";
import { PrismaClient } from "@prisma/client";
import sgMail from "@sendgrid/mail";
import { Queue, Worker } from "bullmq";
import IORedis from "ioredis";
import Handlebars from "handlebars";
import { v4 as uuidv4 } from "uuid";

dotenv.config();
const app = express();
const db = new PrismaClient();
const redis = new IORedis(process.env.REDIS_URL, { maxRetriesPerRequest: null });
sgMail.setApiKey(process.env.SENDGRID_API_KEY);
app.use(cors());
app.use(express.json());

const emailQueue = new Queue("email-nurture", { connection: redis });

app.post("/api/leads", async (req, res) => {
  try {
    const { clientId, name, email, phone, source, notes } = req.body;
    const exists = await db.lead.findFirst({ where: { clientId: Number(clientId), email } });
    if (exists) return res.status(409).json({ error: "既に登録済みです" });
    const lead = await db.lead.create({ data: { clientId: Number(clientId), name, email, phone, source, notes } });
    await scheduleEmailJobs(lead);
    res.status(201).json({ success: true, lead });
  } catch (e) { res.status(500).json({ error: e.message }); }
});

app.get("/api/leads", async (req, res) => {
  const { clientId, status, page=1, limit=50 } = req.query;
  const where = {};
  if (clientId) where.clientId = Number(clientId);
  if (status) where.status = status.toUpperCase();
  const [leads, total] = await Promise.all([
    db.lead.findMany({ where, include: { client: true }, orderBy: { score: "desc" }, skip: (Number(page)-1)*Number(limit), take: Number(limit) }),
    db.lead.count({ where })
  ]);
  res.json({ leads, total });
});

app.post("/api/leads/:id/handover", async (req, res) => {
  const lead = await db.lead.update({ where: { id: Number(req.params.id) }, data: { status: "HANDED_OVER" } });
  await cancelEmailJobs(lead.id);
  res.json({ success: true, lead });
});

async function scheduleEmailJobs(lead) {
  const scenario = await db.emailScenario.findFirst({ where: { clientId: null, isActive: true }, include: { steps: { where: { isActive: true }, orderBy: { stepNumber: "asc" } } } });
  if (!scenario) return;
  for (const step of scenario.steps) {
    const sendAt = new Date(lead.registeredAt);
    sendAt.setDate(sendAt.getDate() + step.sendAtDays);
    if (sendAt <= new Date()) continue;
    await emailQueue.add("send-step-email", { leadId: lead.id, stepId: step.id }, { delay: sendAt.getTime()-Date.now(), jobId: `lead-${lead.id}-step-${step.id}`, attempts: 3 });
    await db.emailJob.create({ data: { leadId: lead.id, stepId: step.id, scheduledAt: sendAt } });
  }
}

async function cancelEmailJobs(leadId) {
  const jobs = await emailQueue.getJobs(["waiting","delayed"]);
  for (const job of jobs) { if (job.data?.leadId === leadId) await job.remove(); }
  await db.emailJob.updateMany({ where: { leadId, status: "PENDING" }, data: { status: "CANCELLED" } });
}

new Worker("email-nurture", async (job) => {
  const { leadId, stepId } = job.data;
  const [lead, step] = await Promise.all([
    db.lead.findUnique({ where: { id: leadId }, include: { client: true } }),
    db.emailStep.findUnique({ where: { id: stepId } })
  ]);
  if (!lead || !step || lead.unsubscribed || lead.status === "HANDED_OVER") return;
  const vars = { name: lead.name, clientName: lead.client.displayName, unsubscribeUrl: `${process.env.APP_URL}/unsubscribe/${lead.id}` };
  const [res2] = await sgMail.send({
    to: lead.email,
    from: { email: "noreply@tonari-mail.jp", name: lead.client.displayName },
    replyTo: { email: "noreply@tonari-mail.jp", name: lead.client.displayName },
    subject: Handlebars.compile(step.subject)(vars),
    html: Handlebars.compile(step.bodyHtml)(vars),
    text: Handlebars.compile(step.bodyText)(vars),
    trackingSettings: { clickTracking: { enable: true }, openTracking: { enable: true } },
    customArgs: { lead_id: String(leadId), step_id: String(stepId) }
  });
  await db.emailLog.create({ data: { id: uuidv4(), leadId, stepId, sendgridMessageId: res2.headers["x-message-id"] } });
  await db.emailJob.updateMany({ where: { leadId, stepId, status: "PENDING" }, data: { status: "DONE", processedAt: new Date() } });
}, { connection: redis, concurrency: 10 });

app.post("/api/webhooks/sendgrid", async (req, res) => {
  res.status(200).send("OK");
  for (const ev of req.body) {
    const { event: type, lead_id, step_id, timestamp } = ev;
    if (!lead_id) continue;
    const leadId = Number(lead_id), stepId = Number(step_id), ts = new Date(timestamp*1000);
    try {
      if (type==="open") { await db.emailLog.updateMany({ where:{leadId,stepId}, data:{openedAt:ts} }); await updateScore(leadId,stepId,"open"); }
      if (type==="click") { await db.emailLog.updateMany({ where:{leadId,stepId}, data:{clickedAt:ts} }); await updateScore(leadId,stepId,"click"); }
      if (type==="unsubscribe"||type==="spamreport") { await db.lead.update({ where:{id:leadId}, data:{status:"UNSUBSCRIBED",unsubscribed:true} }); await cancelEmailJobs(leadId); }
    } catch(e) { console.error(e.message); }
  }
});

const HOT=70;
async function updateScore(leadId, stepId, action) {
  const step = stepId ? await db.emailStep.findUnique({ where:{id:stepId} }) : null;
  const delta = action==="open"?(step?.scoreOnOpen??5):action==="click"?(step?.scoreOnClick??10):action==="reply"?30:5;
  const lead = await db.lead.update({ where:{id:leadId}, data:{score:{increment:delta},lastActivityAt:new Date()} });
  if (lead.score>=HOT && lead.status==="ACTIVE") {
    await db.lead.update({ where:{id:leadId}, data:{status:"HOT"} });
    const ex = await db.hotLeadAlert.findFirst({ where:{leadId,status:"PENDING"} });
    if (!ex) await db.hotLeadAlert.create({ data:{leadId,clientId:lead.clientId,triggerReason:action==="reply"?"reply":"score_threshold"} });
  }
}

app.get("/api/kpi", async (req, res) => {
  const where = req.query.clientId ? { clientId: Number(req.query.clientId) } : {};
  const [total,hot,handed,conv,logs,opened] = await Promise.all([
    db.lead.count({where}), db.lead.count({where:{...where,status:"HOT"}}),
    db.lead.count({where:{...where,status:"HANDED_OVER"}}), db.lead.count({where:{...where,status:"CONVERTED"}}),
    db.emailLog.count({where:{lead:where}}), db.emailLog.count({where:{lead:where,openedAt:{not:null}}})
  ]);
  res.json({totalLeads:total,hotLeads:hot,handedOver:handed,converted:conv,totalEmailsSent:logs,openRate:logs?Math.round(opened/logs*100):0});
});

app.get("/api/clients", async(_,res)=>res.json(await db.client.findMany({where:{isActive:true}})));
app.post("/api/clients", async(req,res)=>{
  const client = await db.client.create({data:{name:req.body.name,displayName:req.body.displayName,plan:req.body.plan??"STARTER"}});
  res.status(201).json({success:true,client});
});
app.get("/api/scenarios",async(_,res)=>res.json(await db.emailScenario.findMany({include:{steps:{orderBy:{stepNumber:"asc"}}}})));

const PORT = process.env.PORT||4000;
app.listen(PORT,()=>console.log(`TONARI. API running on port ${PORT}`));
export default app;
