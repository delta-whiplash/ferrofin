-- expand: add the transcode generation columns.
--
-- The DT design (docs/investigations/postgres-transcode-design.md, sections
-- 4.1 and 4.7) continues a transcode after its owner dies: a takeover fences a
-- new generation and resumes at the last committed segment + 1, never
-- rewriting a segment number a client may still fetch (D4). The row therefore
-- records where this generation started ("RunStartSegment"), the resume
-- boundary a drain committed ("HandoffSegment"), how many times the output has
-- been taken over ("Attempt"), and the owner's ffmpeg pid ("ProcessId", for
-- diagnostics and the retry rule of section 4.4).
--
-- All four are additive with defaults, so an older binary's rows and a fresh
-- database stay valid, and nothing is backfilled: the new runtime writes them.
-- On SQLite the cluster runtime does not run (I7) and the columns keep their
-- defaults.
ALTER TABLE "FerrofinTranscodeJobs" ADD COLUMN "ProcessId" INTEGER NULL;
ALTER TABLE "FerrofinTranscodeJobs" ADD COLUMN "RunStartSegment" INTEGER NOT NULL DEFAULT 0;
ALTER TABLE "FerrofinTranscodeJobs" ADD COLUMN "HandoffSegment" INTEGER NULL;
ALTER TABLE "FerrofinTranscodeJobs" ADD COLUMN "Attempt" INTEGER NOT NULL DEFAULT 0;
