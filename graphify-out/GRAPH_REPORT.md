# Graph Report - davmobile  (2026-12-17)

## Corpus Check
- 12 files · ~16,903 words
- Verdict: corpus is large enough that graph structure adds value.
- Unclassified: 39 file(s) not represented in the graph (top: .csv 24, .stl 6, .ino 5)
- WARNING: 39 of 56 files seen (70%) have no supported extractor and are missing from this graph entirely. It may look complete while representing only part of the codebase.

## Summary
- 190 nodes · 353 edges · 11 communities (10 shown, 1 thin omitted)
- Extraction: 100% EXTRACTED · 0% INFERRED · 0% AMBIGUOUS
- Token cost: 0 input · 0 output

## Graph Freshness
- Built from commit: `04c03034`
- Run `git rev-parse HEAD` and compare to check if the graph is stale.
- Run `graphify update .` after code changes (no API cost).

## Community Hubs (Navigation)
- generar_escudo_solar_bme280.py
- fusion360_escudo_solar_bme280.py
- pronostico_chronos.py
- FASE B — Gestor de redes WiFi (almacenamiento + conexión)
- actualizar_pronosticos.py
- Especificación Técnica de Modelado CAD: Escudo de Radiación Solar para BME280 (Optimizado para Fusion 360 MCP)
- steps
- Guía de Ejecución — Sistema de Pronóstico IA (DAV Mobile)
- MASTER DESIGN SYSTEM — DAV Mobile Station v5.0 (`--persist`)
- DAV Mobile Station - Liceo San Nicolás

## God Nodes (most connected - your core abstractions)
1. `add_xy_interlock_and_hex_hole()` - 14 edges
2. `build_louver_skirt_and_pillars()` - 14 edges
3. `build_comp1_base_mount()` - 14 edges
4. `build_open_ring()` - 13 edges
5. `build_base()` - 13 edges
6. `build_comp4_top_cap()` - 13 edges
7. `build_comp3_blind_ring()` - 13 edges
8. `mm()` - 12 edges
9. `extrude_all_profiles()` - 12 edges
10. `add_mounting_arm()` - 11 edges

## Surprising Connections (you probably didn't know these)
- None detected - all connections are within the same source files.

## Import Cycles
- None detected.

## Communities (11 total, 1 thin omitted)

### Community 0 - "generar_escudo_solar_bme280.py"
Cohesion: 0.17
Nodes (16): add_xy_interlock_and_hex_hole(), build_comp1_base_mount(), build_comp2_open_ring(), build_comp3_blind_ring(), build_comp4_top_cap(), build_comp5_hex_pin(), build_louver_skirt_and_pillars(), create_offset_xy_plane() (+8 more)

### Community 1 - "fusion360_escudo_solar_bme280.py"
Cohesion: 0.24
Nodes (26): add_capsule(), add_circle(), add_mounting_arm(), add_parameters(), add_polygon(), add_rectangle(), add_sensor_guides(), annular_profile() (+18 more)

### Community 2 - "pronostico_chronos.py"
Cohesion: 0.10
Nodes (8): cargar_pipeline_chronos(), descargar_historico_arcgis(), evaluar_alertas(), generar_pronostico_completo(), inferencia_chronos(), preparar_series_horarias(), pronostico_ecuacion_horaria(), publicar_en_arcgis()

### Community 3 - "FASE B — Gestor de redes WiFi (almacenamiento + conexión)"
Cohesion: 0.09
Nodes (22): 0. Resultado de la revisión (estado actual de v5), A1. BME280: reintento y diagnóstico, A2. MPU-9250: lecturas seguras (reemplazar los bloques de lectura), B1. Includes y globales (al inicio del archivo, tras los includes existentes), B2. Persistencia (Preferences / NVS), B3. Conexión, B4. Flujo en `setup()` (reemplaza el bloque "5. Conexión WiFi"), B5. Reconexión en marcha (reemplaza la reconexión bloqueante) (+14 more)

### Community 4 - "actualizar_pronosticos.py"
Cohesion: 0.13
Nodes (4): calcular_pronostico_variable(), cargar_historico_local(), generar_pronosticos_completos(), obtener_datos_actuales()

### Community 5 - "Especificación Técnica de Modelado CAD: Escudo de Radiación Solar para BME280 (Optimizado para Fusion 360 MCP)"
Cohesion: 0.11
Nodes (18): 1. Contexto e Instrucciones para el Agente IA (Fusion 360 MCP), 2. Parámetros Dimensionales del Sensor BME280 (Datos de Entrada), 3. Arquitectura del Ensamblaje (4 Componentes Modulares), 4. Secuencia Algorítmica de Operaciones para Fusion 360 MCP, 5. Ensamblaje Final en Fusion 360 (Joints), 6. Parámetros de Exportación e Impresión (Slicer), COMPONENTE 1: `Comp_2_Open_Ring` (Anillo Ventilado Estándar), COMPONENTE 2: `Comp_4_Top_Cap` (Tapa Superior Ciega con Escudo Térmico) (+10 more)

### Community 6 - "steps"
Cohesion: 0.11
Nodes (17): runs-on, steps, ARCGIS_PASSWORD, ARCGIS_USERNAME, jobs, build, name, on (+9 more)

### Community 7 - "Guía de Ejecución — Sistema de Pronóstico IA (DAV Mobile)"
Cohesion: 0.29
Nodes (6): 1. Requisitos Previos en Windows, 2. Instalación del Entorno Virtual (Paso a Paso), 3. Configuración (.env), 4. Ejecución Manual de Prueba, 5. Automatización en Windows (Cada 1 Hora), Guía de Ejecución — Sistema de Pronóstico IA (DAV Mobile)

### Community 8 - "MASTER DESIGN SYSTEM — DAV Mobile Station v5.0 (`--persist`)"
Cohesion: 0.33
Nodes (5): 1. Diales de Configuración (`UI/UX Pro Max Dials`), 2. Dirección Estética: Spatial UI + Dark Soft Neumorphism, 3. Componente Insignia: Glassy Navigation Tabs V7 (Inspirado en Video), 4. Semántica de Color Agrícola y Telemetría, MASTER DESIGN SYSTEM — DAV Mobile Station v5.0 (`--persist`)

### Community 9 - "DAV Mobile Station - Liceo San Nicolás"
Cohesion: 0.50
Nodes (3): Características, DAV Mobile Station - Liceo San Nicolás, Instalación y Uso

## Knowledge Gaps
- **1 thin communities (<3 nodes) omitted from report** — run `graphify query` to explore isolated nodes.

## Suggested Questions
_Questions this graph is uniquely positioned to answer:_

- **Should `pronostico_chronos.py` be split into smaller, more focused modules?**
  _Cohesion score 0.10333333333333333 - nodes in this community are weakly interconnected._
- **Should `FASE B — Gestor de redes WiFi (almacenamiento + conexión)` be split into smaller, more focused modules?**
  _Cohesion score 0.08695652173913043 - nodes in this community are weakly interconnected._
- **Should `actualizar_pronosticos.py` be split into smaller, more focused modules?**
  _Cohesion score 0.13333333333333333 - nodes in this community are weakly interconnected._
- **Should `Especificación Técnica de Modelado CAD: Escudo de Radiación Solar para BME280 (Optimizado para Fusion 360 MCP)` be split into smaller, more focused modules?**
  _Cohesion score 0.10526315789473684 - nodes in this community are weakly interconnected._
- **Should `steps` be split into smaller, more focused modules?**
  _Cohesion score 0.1111111111111111 - nodes in this community are weakly interconnected._