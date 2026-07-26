# File Download & Analytics Service

Service for downloading files from remote API and analyzing digit frequencies.

## Added Live Demo

The project is deployed on Render's free tier and available at:

**Live URL**: [https://download-manager-fcn9.onrender.com](https://download-manager-fcn9.onrender.com)

**API Documentation**: [https://download-manager-fcn9.onrender.com/docs](https://download-manager-fcn9.onrender.com/docs)

> On Render's free tier, the service may "sleep" after 15 minutes of inactivity. The first request after a period of inactivity may take 15-30 seconds to wake up.

## Features

- Download files from remote server with progress tracking (SSE)
- List downloaded files with pagination
- Calculate digit frequency statistics for selected or all files
- Real-time progress updates via Server-Sent Events

## Project Structure

```
├── static/
│   ├── index.html          # Download manager UI
│   └── calculations.html   # File list and statistics UI
├── downloads/               # Downloaded files (created automatically)
├── server.py               # Main application
├── requirements.txt        # Python dependencies
└── .gitignore
```

## Installation

```bash
# Clone the repository
git clone https://github.com/vino-caliente/download_manager.git
cd download_manager

# Install dependencies
pip install -r requirements.txt
```

## Running the Server

```bash
python server.py
```

The server will start at `http://127.0.0.1:8000`

## API Documentation

Interactive API documentation is available at:

**Swagger UI**: `http://127.0.0.1:8000/docs`

## Endpoints

| Method | Endpoint | Description |
|--------|----------|-------------|
| GET | `/download_info_stream` | SSE stream for download progress |
| POST | `/download` | Start file download |
| DELETE | `/download` | Cancel ongoing download |
| GET | `/file_list` | Get paginated list of downloaded files |
| POST | `/calculate` | Calculate digit statistics for files |

## Usage

### 1. Download Files

Open `http://127.0.0.1:8000` and click **Start Download**. Progress updates will appear in real-time via SSE. Then you can click **Stop Downloading**.

### 2. View Downloaded Files

Open `http://127.0.0.1:8000/static/calculations.html` to see the list of downloaded files with pagination.

- Click on files to select them
- Use **Select All** or **Select Page** to choose multiple files
- Click **Calculate** to analyze selected files

### 3. Calculate Statistics

The `/calculate` endpoint returns digit frequency statistics:

**Request:**
```json
["file1.txt", "file2.txt"]
```

**Response:**
```json
{
    "file1.txt": [1, 2, 3, 4, 5, 6, 7, 8, 9, 10],
    "file2.txt": [5, 6, 7, 8, 9, 1, 2, 3, 4, 0],
    "total": [6, 8, 10, 12, 14, 7, 9, 11, 13, 10]
}
```

## UI Pages

- **index.html** - Download manager with start/stop controls
- **calculations.html** - File list with pagination and statistics

## Tech Stack

- Python 3.12+
- FastAPI
- Uvicorn (ASGI server)
- HTTPX (async HTTP client)
