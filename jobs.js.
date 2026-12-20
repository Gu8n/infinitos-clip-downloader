
// INFINITOS CLIP V2 - cliente de trabajos multimedia en segundo plano
async function waitForMediaJob(taskId, statusBox, button, originalText) {
  try {
    while (true) {
      const response = await fetch(API + "/api/job-status/" + encodeURIComponent(taskId));
      const job = await response.json();
      if (!response.ok) throw new Error(job.detail || "No se pudo consultar el trabajo.");
      const pct = Number(job.progress_percent || 0);
      statusBox.textContent = (job.message || "Procesando...") + " (" + pct + "%)";
      if (job.status === "completed") {
        statusBox.textContent = "✓ Archivo listo. Iniciando descarga...";
        const link = document.createElement("a");
        link.href = API + "/api/job-download/" + encodeURIComponent(taskId);
        link.download = job.filename || "infinitos-video.mp4";
        document.body.appendChild(link);
        link.click();
        link.remove();
        statusBox.textContent = "✓ Descarga solicitada. Revisa los archivos de tu celular.";
        return;
      }
      if (job.status === "failed" || job.status === "cancelled") {
        throw new Error(job.message || "El trabajo no pudo terminar.");
      }
      await sleep(2500);
    }
  } catch (error) {
    statusBox.textContent = "Error: " + error.message;
  } finally {
    if (button) {
      button.disabled = false;
      if (originalText) button.textContent = originalText;
    }
  }
}

async function downloadFullHD() {
  const url = el("videoUrl").value.trim();
  const button = el("downloadFullBtn");
  if (!url) {
    show("inspectResult", "Pega primero el enlace M3U8.");
    return;
  }
  const old = button.textContent;
  button.disabled = true;
  button.textContent = "INICIANDO DESCARGA HD...";
  show("inspectResult", "Validando la transmisión y preparando la descarga HD...");
  try {
    const response = await fetch(API + "/api/download-full", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({url})
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "No se pudo iniciar la descarga.");
    if (!data.task_id) throw new Error("El servidor no devolvió el identificador del trabajo.");
    await waitForMediaJob(data.task_id, el("inspectResult"), button, old);
  } catch (error) {
    show("inspectResult", "Error: " + error.message);
    button.disabled = false;
    button.textContent = old;
  }
}

async function downloadClipValues(start, end, button) {
  const url = el("videoUrl").value.trim();
  if (!url || !start || !end) {
    show("manualResult", "Completa el enlace, inicio y final.");
    return;
  }
  const old = button.textContent;
  button.disabled = true;
  button.textContent = "PONIENDO EN COLA...";
  show("manualResult", "Validando el tramo y preparando el clip...");
  try {
    const response = await fetch(API + "/api/create-clip", {
      method: "POST",
      headers: {"Content-Type": "application/json"},
      body: JSON.stringify({url, start, end})
    });
    const data = await response.json();
    if (!response.ok) throw new Error(data.detail || "No se pudo iniciar el clip.");
    if (!data.task_id) throw new Error("El servidor no devolvió el identificador del trabajo.");
    await waitForMediaJob(data.task_id, el("manualResult"), button, old);
  } catch (error) {
    show("manualResult", "Error: " + error.message);
    button.disabled = false;
    button.textContent = old;
  }
}
