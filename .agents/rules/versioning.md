# Esquema de Versionado — DAV Mobile Station

La versión actual es **`v0.5.1.3`** y sigue el formato **`vMAJOR.MAJOR_PROTO.FEATURE.PATCH`** (`A.B.C.D`):

1. **Primer índice (`A`):** cambios en versión definitiva (lanzamiento definitivo / mayor).
2. **Segundo índice (`B`):** cambios drásticos o arquitectónicos sin cambiar de versión definitiva.
3. **Tercer índice (`C`):** cambios o agregados de funcionalidades.
4. **Cuarto índice (`D`):** cambios pequeños (textos, tamaños de letra, ajustes visuales menores, correcciones puntuales).

Al actualizar la versión, reflejarla siempre en `index.html` (`<title>` y encabezado principal) y en `dav_mobile/dav_mobile_v5/dav_mobile_v5.ino` (cabecera, `bienvenidaImpacto()` y banner de `setup()`).
