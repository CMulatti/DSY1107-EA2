import { getAccessToken } from './auth.js'
import { getConfig } from './config.js'

// Returns { ok, status, cuerpo }, like the functions in api.js.
export async function listarMetricas() {
  // Full address of the metrics route in the API Gateway, set in config.json as "metricasUrl".
  const url = getConfig().metricasUrl
  try {
    const respuesta = await fetch(url, {
      headers: { Authorization: `Bearer ${getAccessToken()}` },
    })
    const cuerpo = await respuesta.json().catch(() => null)
    return { ok: respuesta.ok, status: respuesta.status, cuerpo }
  } catch (e) {
    return { ok: false, status: 0, cuerpo: 'No se pudo conectar con la API de métricas' }
  }
}