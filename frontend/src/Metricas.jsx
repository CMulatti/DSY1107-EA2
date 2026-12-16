import { useEffect, useState } from 'react'
import { listarMetricas } from './MetricasApi.js'
import "./index.css"

// Must match app.cobertura.umbral-aprobadas in the notificaciones service.
const UMBRAL_ALERTA = 3
const UMBRAL_CRITICO = 6

function nivelDe(aprobadas) {
  if (aprobadas >= UMBRAL_CRITICO) return 'critico'
  if (aprobadas >= UMBRAL_ALERTA) return 'riesgo'
  return 'normal'
}

const ETIQUETAS = {
  critico: 'Cobertura crítica',
  riesgo: 'Riesgo de cobertura',
  normal: 'Normal',
}

export default function Metricas() {
  const [metricas, setMetricas] = useState([])
  const [error, setError] = useState(null)
  const [cargando, setCargando] = useState(false)

  async function cargar() {
    setCargando(true)
    setError(null)
    const resultado = await listarMetricas()
    if (resultado.ok) {
      setMetricas(resultado.cuerpo)
    } else {
      setError(`${resultado.status}: ${JSON.stringify(resultado.cuerpo)}`)
    }
    setCargando(false)
  }

  // Load the data when the tab opens.
  useEffect(() => {
    cargar()
  }, [])

  return (
    <section>
      <h2>Métricas de vacaciones (RR. HH.)</h2>
      <p>
        Calculadas por el microservicio analitica a partir de los eventos de Kafka.
        {' '}<button onClick={cargar}>Actualizar</button>
      </p>

      {error && <p className="error">{error}</p>}
      {cargando && <p>Cargando…</p>}
      {!cargando && !error && metricas.length === 0 && <p>Aún no hay métricas.</p>}

      {metricas.length > 0 && (
        <table className="tabla-metricas">
          <thead>
            <tr>
              <th>Mes</th>
              <th>Creadas</th>
              <th>Aprobadas</th>
              <th>Rechazadas</th>
              <th>Días aprobados</th>
              <th>Cobertura</th>
            </tr>
          </thead>
         <tbody>
            {metricas.map((m) => {
                const nivel = nivelDe(m.approved)
                return (
                <tr key={m.period}>
                    <td>{m.period}</td>
                    <td>{m.created}</td>
                    <td>{m.approved}</td>
                    <td>{m.rejected}</td>
                    <td>{m.approvedDays}</td>
                    <td className={nivel}>{ETIQUETAS[nivel]}</td>
                </tr>)
            })}
        </tbody>
        </table>
      )}
    </section>
  )
}