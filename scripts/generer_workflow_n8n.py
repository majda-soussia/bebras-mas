import json
from pathlib import Path

Path("workflows").mkdir(exist_ok=True)

workflow = {
    "name": "BEBRAS MAS — Orchestration & Validation Humaine (H1/H2)",
    "nodes": [
        {"parameters": {}, "id": "n-manual", "name": "Déclencheur Manuel", "type": "n8n-nodes-base.manualTrigger", "typeVersion": 1, "position": [180, 220]},
        {"parameters": {"httpMethod": "POST", "path": "bebras-run", "options": {}}, "id": "n-webhook", "name": "Webhook Campagne", "type": "n8n-nodes-base.webhook", "typeVersion": 2, "position": [180, 420]},
        {
            "parameters": {
                "assignments": {
                    "assignments": [
                        {"id": "a1", "name": "databricks_host", "value": "https://REMPLACER-WORKSPACE.cloud.databricks.com", "type": "string"},
                        {"id": "a2", "name": "job_id", "value": "118287322560196", "type": "string"},
                        {"id": "a3", "name": "campagne_annee", "value": "={{ $json.body?.campagne_annee ?? '2024' }}", "type": "string"},
                        {"id": "a4", "name": "resume_run_id", "value": "={{ $json.body?.resume_run_id ?? '' }}", "type": "string"},
                        {"id": "a5", "name": "approve_h2", "value": "={{ $json.body?.approve_h2 ?? 'false' }}", "type": "string"},
                        {"id": "a6", "name": "approve_h1", "value": "={{ $json.body?.approve_h1 ?? 'false' }}", "type": "string"},
                        {"id": "a7", "name": "approbateur", "value": "={{ $json.body?.approbateur ?? 'majda' }}", "type": "string"}
                    ]
                },
                "options": {}
            },
            "id": "n-config", "name": "Config Databricks", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [420, 320]
        },
        {
            "parameters": {
                "method": "POST",
                "url": "={{ $json.databricks_host }}/api/2.1/jobs/run-now",
                "authentication": "genericCredentialType",
                "genericAuthType": "httpHeaderAuth",
                "sendBody": True,
                "specifyBody": "json",
                "jsonBody": "={{ JSON.stringify({ job_id: Number($json.job_id), job_parameters: { campagne_annee: $json.campagne_annee, resume_run_id: $json.resume_run_id, approve_h2: $json.approve_h2, approve_h1: $json.approve_h1, approbateur: $json.approbateur } }) }}",
                "options": {}
            },
            "id": "n-run", "name": "Lancer Job Databricks", "type": "n8n-nodes-base.httpRequest", "typeVersion": 4.2, "position": [660, 320]
        },
        {"parameters": {"amount": 20, "unit": "seconds"}, "id": "n-wait", "name": "Attendre 20s", "type": "n8n-nodes-base.wait", "typeVersion": 1.1, "position": [900, 320]},
        {
            "parameters": {
                "method": "GET",
                "url": "={{ $('Config Databricks').item.json.databricks_host }}/api/2.1/jobs/runs/get?run_id={{ $('Lancer Job Databricks').item.json.run_id }}",
                "authentication": "genericCredentialType",
                "genericAuthType": "httpHeaderAuth",
                "options": {}
            },
            "id": "n-poll", "name": "Statut du Job", "type": "n8n-nodes-base.httpRequest", "typeVersion": 4.2, "position": [1120, 320]
        },
        {
            "parameters": {
                "jsCode": "const s = $json.state?.life_cycle_state || '';\nconst done = ['TERMINATED', 'SKIPPED', 'INTERNAL_ERROR'].includes(s);\nconst taskRunId = $json.tasks?.[0]?.run_id || $('Lancer Job Databricks').item.json.run_id;\nreturn [{ json: { ...$json, est_termine: done, task_run_id: taskRunId } }];"
            },
            "id": "n-check", "name": "Vérifier Fin", "type": "n8n-nodes-base.code", "typeVersion": 2, "position": [1320, 320]
        },
        {
            "parameters": {
                "conditions": {
                    "options": {"caseSensitive": True, "typeValidation": "strict"},
                    "conditions": [{"id": "c-done", "leftValue": "={{ $json.est_termine }}", "rightValue": True, "operator": {"type": "boolean", "operation": "equals"}}],
                    "combinator": "and"
                }
            },
            "id": "n-if", "name": "Job Terminé ?", "type": "n8n-nodes-base.if", "typeVersion": 2.2, "position": [1520, 320]
        },
        {
            "parameters": {
                "method": "GET",
                "url": "={{ $('Config Databricks').item.json.databricks_host }}/api/2.1/jobs/runs/get-output?run_id={{ $json.task_run_id }}",
                "authentication": "genericCredentialType",
                "genericAuthType": "httpHeaderAuth",
                "options": {}
            },
            "id": "n-output", "name": "Lire Sortie Notebook", "type": "n8n-nodes-base.httpRequest", "typeVersion": 4.2, "position": [1740, 260]
        },
        {
            "parameters": {
                "jsCode": "const raw = $json.notebook_output?.result || '';\nlet parsed = {};\ntry { parsed = JSON.parse(raw); } catch (e) { parsed = { status: 'FAILED', raw }; }\nconst st = parsed.status || $json.metadata?.state?.result_state || 'FAILED';\nconst runId = parsed.run_id || '';\nlet categorie = 'ERROR';\nif (st === 'WAITING_H2_APPROVAL') categorie = 'H2';\nelse if (st === 'WAITING_H1_APPROVAL') categorie = 'H1';\nelse if (st.startsWith('SUCCESS')) categorie = 'SUCCESS';\nreturn [{ json: { pipeline_run_id: runId, status: st, categorie, job_run_id: $('Lancer Job Databricks').item.json.run_id } }];"
            },
            "id": "n-parse", "name": "Parser Verdict ET5", "type": "n8n-nodes-base.code", "typeVersion": 2, "position": [1960, 260]
        },
        {
            "parameters": {
                "rules": {
                    "values": [
                        {"conditions": {"conditions": [{"leftValue": "={{ $json.categorie }}", "rightValue": "H2", "operator": {"type": "string", "operation": "equals"}}], "combinator": "and"}, "renameOutput": True, "outputKey": "H2"},
                        {"conditions": {"conditions": [{"leftValue": "={{ $json.categorie }}", "rightValue": "H1", "operator": {"type": "string", "operation": "equals"}}], "combinator": "and"}, "renameOutput": True, "outputKey": "H1"},
                        {"conditions": {"conditions": [{"leftValue": "={{ $json.categorie }}", "rightValue": "SUCCESS", "operator": {"type": "string", "operation": "equals"}}], "combinator": "and"}, "renameOutput": True, "outputKey": "SUCCESS"}
                    ]
                },
                "options": {"fallbackOutput": "extra"}
            },
            "id": "n-switch", "name": "Router H1/H2/Succès", "type": "n8n-nodes-base.switch", "typeVersion": 3.2, "position": [2180, 260]
        },
        {"parameters": {"assignments": {"assignments": [{"id": "h2m", "name": "message_notification", "value": "=[PAUSE ET5 - H2] Imputation > 10% détectée. Relancer avec resume_run_id={{ $json.pipeline_run_id }} et approve_h2=true.", "type": "string"}]}}, "id": "n-h2", "name": "Notif Approbation H2", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [2460, 80]},
        {"parameters": {"assignments": {"assignments": [{"id": "h1m", "name": "message_notification", "value": "=[PAUSE ET5 - H1] Audit 11/11 PASS ! Relancer avec resume_run_id={{ $json.pipeline_run_id }}, approve_h2=true et approve_h1=true.", "type": "string"}]}}, "id": "n-h1", "name": "Notif Approbation H1", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [2460, 220]},
        {"parameters": {"assignments": {"assignments": [{"id": "okm", "name": "message_notification", "value": "=[SUCCÈS] Pipeline {{ $json.pipeline_run_id }} certifié ({{ $json.status }}). Gold prêt pour Power BI !", "type": "string"}]}}, "id": "n-ok", "name": "Notif Succès Gold", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [2460, 360]},
        {"parameters": {"assignments": {"assignments": [{"id": "erm", "name": "message_notification", "value": "=[ERREUR] Pipeline {{ $json.pipeline_run_id }} en échec ({{ $json.status }}).", "type": "string"}]}}, "id": "n-err", "name": "Notif Erreur", "type": "n8n-nodes-base.set", "typeVersion": 3.4, "position": [2460, 500]}
    ],
    "connections": {
        "Déclencheur Manuel": {"main": [[{"node": "Config Databricks", "type": "main", "index": 0}]]},
        "Webhook Campagne": {"main": [[{"node": "Config Databricks", "type": "main", "index": 0}]]},
        "Config Databricks": {"main": [[{"node": "Lancer Job Databricks", "type": "main", "index": 0}]]},
        "Lancer Job Databricks": {"main": [[{"node": "Attendre 20s", "type": "main", "index": 0}]]},
        "Attendre 20s": {"main": [[{"node": "Statut du Job", "type": "main", "index": 0}]]},
        "Statut du Job": {"main": [[{"node": "Vérifier Fin", "type": "main", "index": 0}]]},
        "Vérifier Fin": {"main": [[{"node": "Job Terminé ?", "type": "main", "index": 0}]]},
        "Job Terminé ?": {"main": [[{"node": "Lire Sortie Notebook", "type": "main", "index": 0}], [{"node": "Attendre 20s", "type": "main", "index": 0}]]},
        "Lire Sortie Notebook": {"main": [[{"node": "Parser Verdict ET5", "type": "main", "index": 0}]]},
        "Parser Verdict ET5": {"main": [[{"node": "Router H1/H2/Succès", "type": "main", "index": 0}]]},
        "Router H1/H2/Succès": {
            "main": [
                [{"node": "Notif Approbation H2", "type": "main", "index": 0}],
                [{"node": "Notif Approbation H1", "type": "main", "index": 0}],
                [{"node": "Notif Succès Gold", "type": "main", "index": 0}],
                [{"node": "Notif Erreur", "type": "main", "index": 0}]
            ]
        }
    },
    "settings": {"executionOrder": "v1"}
}

out = Path("workflows/bebras_orchestration_n8n.json")
out.write_text(json.dumps(workflow, ensure_ascii=False, indent=2), encoding="utf-8")
print(f"[OK] Workflow n8n mis à jour : {out}")