"""
Launcher: lets the program be started from the project folder with  py main.py [options].
The program itself is Mesh-Join/main.py (the assignment puts the Python project in Mesh-Join).
"""
import os
import runpy

if __name__ == "__main__":
    runpy.run_path(os.path.join(os.path.dirname(os.path.abspath(__file__)), "Mesh-Join", "main.py"),
                   run_name="__main__")
