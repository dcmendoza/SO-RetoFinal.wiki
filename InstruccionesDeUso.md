
# 📦 Proyecto: Sistema de Backup Seguro con Compresión Clásica y Paralelismo en Python

Este sistema permite crear backups comprimidos y encriptados de carpetas seleccionadas, usando algoritmos clásicos (GZIP, BZIP2, ZIP), encriptación AES-256, y almacenamiento en múltiples destinos (local, externo, USB fragmentado, Google Drive). Usa **Dask** para paralelismo en la compresión.

---

## ✅ Requisitos

- Python 3.8 o superior
- Sistema operativo: Windows
- Acceso a internet (solo para subir a Google Drive)

---

## ⚙️ Instalación

### 1. Clona o descarga el proyecto

Coloca los siguientes archivos en una misma carpeta:

```

/ProyectoBackup/
├── backup\_seguro\_dask.py
├── client\_secrets.json  ← Archivo de autenticación OAuth 2.0

````

### 2. (Opcional) Crea un entorno virtual

```bash
python -m venv venv
venv\Scripts\activate      # Windows
````

### 3. Instala las dependencias necesarias

```bash
pip install -r requirements.txt
```

---

## ▶️ Ejecución del programa

Ejecuta la aplicación con:

```bash
python backup_seguro_dask.py
```

Se abrirá una **interfaz gráfica (GUI)** desde la cual podrás configurar todo el proceso de respaldo.

## 🧰 Funcionalidades principales

* ✅ Selección de múltiples carpetas a respaldar
* ✅ Compresión paralela con GZIP, BZIP2 y ZIP
* ✅ Archivo `.tar` consolidado
* ✅ Encriptación AES-256 (clave mostrada en GUI)
* ✅ Destinos disponibles:

  * Disco local
  * Disco externo
  * Fragmentos USB (tamaño configurable)
  * Google Drive (requiere conexión y autenticación)
* ✅ Restauración desde archivo `.aes`

---

## 🔁 Restaurar Backup

1. Haz clic en “Restaurar Backup”.
2. Selecciona el archivo `.aes`.
3. Introduce la clave AES mostrada al generar el backup.
4. Elige la carpeta destino.
5. El contenido será desencriptado y descomprimido automáticamente.
