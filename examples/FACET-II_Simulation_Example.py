"""Process FACET-II Impact-T simulation archives into standardized data format.

This script processes Impact simulation archives and converts them to a standardized data format.

For each simulation archive (.h5 file) in the input directory, the script:
1. Loads the simulation archive and compares it to a template YAML file (ImpactT.yaml).
2. Extracts differences in lattice elements and header data between the archive and template.
3. Collects run information, particle distributions, and simulation statistics.
4. Populates a SimulatedDataPoint2 object with:
    - Initial and final particle data
    - Screen/observer particle data at intermediate locations
    - Simulation statistics (emittance, beam size, energy, etc.) along the beamline
    - Input parameters that differ from the template
    - Lattice file contents
    - Simulation metadata and run information
5. Saves each processed simulation as an HDF5 file in the output directory.
6. Compiles a summary table of all processed simulations.
7. Optionally combines all processed files into a single HDF5 file.

Command-line Arguments:
    --input_dir: Directory containing Impact simulation archive files (.h5)
                 [default: './examples/data/input/FACET-II_Simulation_Data/']
    --output_dir: Directory to save processed HDF5 files and summary
                  [default: './examples/data/output/FACET-II_Simulation_Example/']
    --lattice_dir: Directory containing lattice files (rfdata*, ImpactT.yaml, etc.)
                   [default: './examples/data/input/FACET-II_Simulation_Data/Lattice_Files/']
    --Combine_Files: Combine all processed files into single HDF5 file after processing
                     [default: 'True']

Required Files in lattice_dir:
    - ImpactT.yaml: Template YAML file for lattice comparison
    - Lattice data files (e.g., rfdata4, rfdata5, rfdata6, rfdata7, rfdata201, rfdata102)

Usage:
    # Process with default paths and combine files
    python FACET-II_Simulation_Example.py
    
    # Process with custom paths without combining
    python FACET-II_Simulation_Example.py \
        --input_dir /path/to/archives \
        --output_dir /path/to/output \
        --lattice_dir /path/to/lattice \
        --Combine_Files False

Dependencies:
    - numpy, pandas, yaml, os, datetime, argparse, shutil
    - impact, pmd_beamphysics
    - data_standard.SimulatedDataPoint2
    - data_standard.combine_files

Output:
    - Individual standardized HDF5 files for each simulation (if Combine_Files=False)
    - summary_table.yaml: Summary of all processed simulations with key parameters
    - FACET-II_Simulation_Example_v<version>.h5: Single merged file (if Combine_Files=True)
      where <version> is the Data_Standard_Version (e.g., _v0.1.0)
"""

import numpy as np


from data_standard import SimulatedDataPoint2
from data_standard import combine_files

import pandas as pd
import os
import yaml
import impact
import datetime
from pmd_beamphysics import ParticleGroup
import argparse
import shutil
import tempfile

SIMULATION_VERSION = "impact-t=3.1.2; lume-impact=0.10.1"
OUTPUT_FILENAME = "FACET-II_Simulation_Example.h5"

def parse_args():
    """
    Parse command-line arguments for the Impact simulation processing script.
    
    Returns:
        argparse.Namespace: Parsed command-line arguments containing:
            - input_dir (str): Directory with Impact simulation archive files (.h5)
                             Default: './examples/data/input/FACET-II_Simulation_Data/'
            - output_dir (str): Directory to save processed HDF5 files and summary
                              Default: './examples/data/output/FACET-II_Simulation_Example/'
            - lattice_dir (str): Directory containing lattice files (rfdata*, yaml, etc.)
                               Default: './examples/data/input/FACET-II_Simulation_Data/Lattice_Files/'
            - Combine_Files (str): Whether to combine all processed files ('True'/'False')
                                 Default: 'True'
    """
    parser = argparse.ArgumentParser(description='Process Impact simulation archives into standardized data format.')
    parser.add_argument('--input_dir', type=str, default='./examples/data/input/FACET-II_Simulation_Data/',
                        help='Directory containing FACET-II experimental data files')
    parser.add_argument('--output_dir', type=str, default='./examples/data/output/FACET-II_Simulation_Example/',
                        help='Directory to save processed HDF5 files and summary')
    parser.add_argument('--lattice_dir', type=str, default='./examples/data/input/FACET-II_Simulation_Data/Lattice_Files/',
                        help='Directory containing lattice files (rfdata*, yaml, etc.)')
    parser.add_argument('--Combine_Files',type=str,default='True',help='Combine all processed files into a single HDF5 file after processing')
    return parser.parse_args()

summary_table = []


# Define units for Impact-T input parameters; these are general to any Impact-T simulation
# Keys are parameter name suffixes, values are their physical units
unit_list = {'b1_gradient': 'T/m','theta0_deg': 'unitless','rf_field_scale': 'V/m','solenoid_field_scale': 'T'}

# Define units for Impact-T simulation output statistics; these are general to any Impact-T simulation
# These parameters are computed by the simulation at multiple z-locations along the beamline
output_unit_list = {
    'cov_x__px': 'm',
    'cov_y__py': 'm',
    'cov_z__pz': 'm',
    'loadbalance_max_n_particle': 'unitless',
    'loadbalance_min_n_particle': 'unitless',
    'max_amplitude_x': 'm',
    'max_amplitude_y': 'm',
    'max_amplitude_z': 'm',
    'max_r': 'm',
    'mean_beta': 'unitless',
    'mean_gamma': 'unitless',
    'mean_kinetic_energy': 'eV',
    'mean_x': 'm',
    'mean_y': 'm',
    'mean_z': 'm',
    'n_particle': 'unitless',
    'norm_emit_x': 'm',
    'norm_emit_y': 'm',
    'norm_emit_z': 'm',
    'sigma_gamma': 'unitless',
    'sigma_x': 'm',
    'sigma_y': 'm',
    'sigma_z': 'm',
    't': 's'
}



def particle_groups_equal(a, b):
    """True if two ParticleGroups hold identical particles."""
    keys = ('x', 'px', 'y', 'py', 'z', 'pz', 't', 'weight', 'status')
    return len(a) == len(b) and a.species == b.species and all(np.array_equal(a[k], b[k]) for k in keys)


def batch_array(values, batch_dims, same):
    """
    Stack one value per simulation into an array whose leading dimension is the batch.

    For batch_dims=() the single value is returned unstacked. If every value in a batch is
    identical (per ``same``), it is stored once with a size-1 batch dimension, which the
    Data Standard broadcasts to every shot.
    """
    if len(batch_dims) == 0:
        values = values[:1]
    elif all(same(values[0], v) for v in values[1:]):
        values = values[:1]
    if isinstance(values[0], ParticleGroup):
        out = np.empty(len(values), dtype=object)
        for i, v in enumerate(values):
            out[i] = v
    else:
        out = np.stack([np.asarray(v) for v in values])
    return out.reshape(out.shape[1:]) if len(batch_dims) == 0 else out


def lattice_comparison(lattice_I_dict, lattice_I_orig_dict, I, I_orig):
    """
    Compare simulation lattice and header data against a template to identify differences.
    Only differences from the template are recorded in data_dict and in the overall DataPoint.
    
    This function performs a comprehensive comparison between a simulation's lattice/header
    configuration and a template configuration. It identifies:
    - Missing elements in either the simulation or template
    - Differing parameter values between simulation and template
    - Header data differences
    
    Args:
        lattice_I_dict (dict): Dictionary of lattice elements from the simulation, keyed by element name.
        lattice_I_orig_dict (dict): Dictionary of lattice elements from the template, keyed by element name.
        I (impact.Impact): Impact simulation object containing the current simulation.
        I_orig (impact.Impact): Impact simulation object containing the template.
    
    Returns:
        tuple: (diff_dict, data_dict) where:
            - diff_dict (dict): Comprehensive record of all differences, including missing elements
                               and value comparisons. Keys use format "name:subkey:I" or "name:subkey:I_ORIG".
            - data_dict (dict): Dictionary containing only the simulation values that differ from
                               the template. Keys use format "name:subkey".
    """
    # Compare lattice elements to original lattice -- we will save original lattice, so only need to store changes.
    
    all_names = set(lattice_I_dict.keys()).union(lattice_I_orig_dict.keys())

    diff_dict = {}
    data_dict = {}
    # Record differences between lattice elements
    for name in all_names:
        if name not in lattice_I_dict:
            # Element missing in simulation lattice
            diff_dict[f"{name}:MISSING_IN_I"] = None
        elif name not in lattice_I_orig_dict:
            # Element missing in template lattice
            diff_dict[f"{name}:MISSING_IN_I_ORIG"] = None
        else:
            # Compare subkeys for elements present in both
            if lattice_I_dict[name] != lattice_I_orig_dict[name]:
                for subkey in lattice_I_dict[name]:
                    if subkey not in lattice_I_orig_dict[name]:
                        # Subkey missing in template
                        diff_dict[f"{name}:{subkey}:MISSING_IN_I_ORIG"] = lattice_I_dict[name][subkey]
                    elif lattice_I_dict[name][subkey] != lattice_I_orig_dict[name][subkey]:
                        # Subkey value differs
                        diff_dict[f"{name}:{subkey}:I"] = lattice_I_dict[name][subkey]
                        data_dict[f"{name}:{subkey}"] = lattice_I_dict[name][subkey]
                        diff_dict[f"{name}:{subkey}:I_ORIG"] = lattice_I_orig_dict[name][subkey]
                for subkey in lattice_I_orig_dict[name]:
                    if subkey not in lattice_I_dict[name]:
                        # Subkey missing in simulation
                        diff_dict[f"{name}:{subkey}:MISSING_IN_I"] = lattice_I_orig_dict[name][subkey]

    # Repeat lattice comparison (redundant, but preserves original logic)
    lattice_I_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I.input['lattice'])}
    lattice_I_orig_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I_orig.input['lattice'])}
    all_names = set(lattice_I_dict.keys()).union(lattice_I_orig_dict.keys())

    for name in all_names:
        if name not in lattice_I_dict:
            diff_dict[f"{name}:MISSING_IN_I"] = None
        elif name not in lattice_I_orig_dict:
            diff_dict[f"{name}:MISSING_IN_I_ORIG"] = None
        else:
            if lattice_I_dict[name] != lattice_I_orig_dict[name]:
                for subkey in lattice_I_dict[name]:
                    if subkey not in lattice_I_orig_dict[name]:
                        diff_dict[f"{name}:{subkey}:MISSING_IN_I_ORIG"] = lattice_I_dict[name][subkey]
                    elif lattice_I_dict[name][subkey] != lattice_I_orig_dict[name][subkey]:
                        diff_dict[f"{name}:{subkey}:I"] = lattice_I_dict[name][subkey]
                        data_dict[f"{name}:{subkey}"] = lattice_I_dict[name][subkey]
                        diff_dict[f"{name}:{subkey}:I_ORIG"] = lattice_I_orig_dict[name][subkey]
                for subkey in lattice_I_orig_dict[name]:
                    if subkey not in lattice_I_dict[name]:
                        diff_dict[f"{name}:{subkey}:MISSING_IN_I"] = lattice_I_orig_dict[name][subkey]

    # Compare header data and record differences
    header_I = I.input.get('header', {})
    header_I_orig = I_orig.input.get('header', {})
    header_keys = set(header_I.keys()).union(header_I_orig.keys())
    for key in header_keys:
        if key not in header_I:
            diff_dict[f"header:{key}:MISSING_IN_I"] = header_I_orig[key]
        elif key not in header_I_orig:
            diff_dict[f"header:{key}:MISSING_IN_I_ORIG"] = header_I[key]
            data_dict[f"header:{key}"] = header_I[key]
        elif header_I[key] != header_I_orig[key]:
            diff_dict[f"header:{key}:I"] = header_I[key]
            data_dict[f"header:{key}"] = header_I[key]
            diff_dict[f"header:{key}:I_ORIG"] = header_I_orig[key]
    return diff_dict, data_dict

def extract_run_info(I):
    """
    Extract and format run information from an Impact simulation.
    
    Extracts metadata about the simulation run, including start time, and formats
    it into a standardized dictionary. Handles various timestamp formats and converts
    them to YYYY-MM-DD date strings.
    
    Args:
        I (impact.Impact): Lume-Impact simulation object (contains all run information)
    
    Returns:
        dict: Dictionary containing run metadata:
            - source (str): Source identifier (always 'Impact simulation')
            - notes (str): Additional notes about the run
            - date (str): Formatted date string (YYYY-MM-DD) or original timestamp if parsing fails
            - Additional fields from I.output['run_info'] if available
    """
    # Extract and format run information
    start_time = I.output['run_info'].get('start_time')
    if start_time:
        try:
            # Parse start_time to date string
            if isinstance(start_time, (int, float)):
                date_str = datetime.datetime.fromtimestamp(start_time).strftime('%Y-%m-%d')
            else:
                date_obj = datetime.datetime.fromisoformat(str(start_time))
                date_str = date_obj.strftime('%Y-%m-%d')
        except Exception:
            date_str = str(start_time)
    else:
        date_str = ""
    run_info = {
        'source': 'Impact simulation',
        'notes': 'Test Batch',
        "date": date_str
    }
    run_info.update(I.output.get('run_info', {}))
    return run_info

def extract_input_file_contents(I):
    """
    Generate the Impact input file and field maps from a simulation object.
    
    LUME-Impact writes the input file, the simulation's field maps, partcl.data, and a
    machine-specific 'run' script. They are written to a temporary directory, so the lattice
    directory is never modified; the input file and field maps are read back.
    
    Args:
        I (impact.Impact): Lume-Impact simulation object.
    
    Returns:
        tuple: (str, dict) Contents of the generated Impact input file, and a dictionary
               mapping field map filename to contents.
    """
    with tempfile.TemporaryDirectory() as temp_dir:
        I.write_input(input_filename='Temp.in', path=temp_dir)
        with open(os.path.join(temp_dir, 'Temp.in'), 'r') as f_input:
            input_contents = f_input.read()
        return input_contents, load_lattice_file_contents(temp_dir)

def load_lattice_file_contents(lattice_dir):
    """
    Load all readable text files from a lattice directory.
    
    Reads all regular files in the specified directory and returns their contents
    as a dictionary. Skips files that cannot be read (binary files, permission issues, etc.).
    Excludes simulation output files (fort.*, partcl.data, etc.) and LUME-Impact's 'run' script.
    
    Args:
        lattice_dir (str): Path to directory containing lattice configuration files.
    
    Returns:
        dict: Dictionary mapping filename (str) to file contents (str) for all readable files.
              Returns empty dict if directory doesn't exist or contains no readable files.
    """
    # Files to exclude (simulation outputs and the machine-specific run script, not lattice files)
    exclude_patterns = ['Temp.in', 'partcl.data', 'run']
    
    # Read all files in the lattice directory
    file_contents = {}
    if os.path.isdir(lattice_dir):
        for filename in os.listdir(lattice_dir):
            # Skip excluded files and fort.* output files
            if filename in exclude_patterns or filename.startswith('fort.'):
                continue
                
            filepath = os.path.join(lattice_dir, filename)
            # Only process regular files, skip directories
            if os.path.isfile(filepath):
                try:
                    with open(filepath, 'r') as f:
                        file_contents[filename] = f.read()
                except (UnicodeDecodeError, PermissionError, OSError):
                    # Skip files that cannot be read as text or have permission issues
                    continue
    return file_contents

def add_datapoints(batch_dims, 
                   I_list, 
                   data_dicts, 
                   run_info, 
                   input_contents, 
                   rfdata_contents, 
                   output_unit_list, 
                   unit_list, 
                   summary_table, 
                   output_dir):
    """
    Process simulation data and create a standardized HDF5 file.
    
    This function consolidates data from one or more Impact simulations into a single
    SimulatedDataPoint2 object, which is then saved as an HDF5 file. It handles:
    - Initial and final particle distributions (as ParticleGroup objects)
    - Intermediate particle data at screen/observer locations
    - Simulation statistics along the beamline (emittance, beam size, energy, etc.)
    - Input parameters that differ from the template
    - Lattice file contents and configuration
    - Run metadata and simulation information
    
    Args:
        batch_dims (list): List of batch dimension sizes. Empty list [] for no batching.
        I_list (list of impact.Impact): List of Impact simulation objects to process.
        data_dicts (list of dict): List of dictionaries containing input parameters that differ
                                    from template for each simulation.
        run_info (dict): Dictionary containing run metadata (source, date, notes).
        input_contents (str): Contents of the Impact input file as a string.
        rfdata_contents (dict): Dictionary mapping lattice filename to file contents.
        output_unit_list (dict): Dictionary mapping output parameter names to their units.
        unit_list (dict): Dictionary mapping input parameter suffixes to their units.
        summary_table (list): List to append summary information to (modified in-place).
        output_dir (str): Directory path where the HDF5 file will be saved.
    
    Returns:
        tuple: (D, summary_table) where:
            - D (SimulatedDataPoint2): The populated data point object.
            - summary_table (list): Updated summary table with this simulation's entry appended.
    """
    D = SimulatedDataPoint2()
    
    # Mapping from Impact particle key to Data Standard data_name and drift z-position.
    # drift_to_z() centers each ParticleGroup at the exact screen location,
    # matching the convention in ml_to_data_standard.py.
    PG_DATA_NAMES = {"PR10241": "241_particles", "L0AFEND": "L0AFEND_particles"}
    PG_DRIFT_Z = {"PR10241": 0.942084, "L0AFEND": 4.127448}

    # The final particles are recorded at the lattice 'stop' element
    stop_element = next((elem['name'] for elem in I_list[0].input['lattice'] if elem.get('type') == 'stop'), 'stop')

    # Add particle data: initial (cathode, an input), intermediate screens/observers and final particles
    for key in I_list[0].output['particles']:
        if key == 'initial_particles':
            location, data_name, read_only = 'VCCF', 'initial_particles', False
        elif key == 'final_particles':
            location, data_name, read_only = stop_element, 'final_particles', True
        else:
            # Use data_name above (e.g. "241_particles")
            location, data_name, read_only = key, PG_DATA_NAMES.get(key, key + "_particles"), True
        particles = []
        for I in I_list:
            P = I.output['particles'][key]
            if key in PG_DRIFT_Z:
                P.drift_to_z(z=PG_DRIFT_Z[key])
            particles.append(P)
        D.add_observable(batch_dims=batch_dims, num_feature_dims=0, location=location,
                         data=batch_array(particles, batch_dims, same=particle_groups_equal), attrs={},
                         data_name=data_name, units='', read_only=read_only)
    
    # Add lattice configuration files (rfdata files, YAML templates, etc.)
    D.add_lattice(lattice_location='included', lattice_files=rfdata_contents)
    
    # Add run metadata (source, date, notes)
    D.add_run_information(source=run_info['source'], date=run_info['date'], notes=run_info['notes'])
    
    # Add simulation-specific metadata (code version, input file, simulation range)
    D.add_simulation_data(
        simulation_start=I_list[0].particles['initial_particles']['mean_z'],
        simulation_end=I_list[0].particles['final_particles']['mean_z'],
        simulation_code='Impact',
        simulation_input_file=input_contents,
        simulation_version=SIMULATION_VERSION
        )
    
    # Add simulation statistics along the beamline (emittance, beam size, energy, z position, ...).
    # Impact-T tracks in time, so the shared coordinate (DATA_LOCATIONS) is the time t of each output step.
    # Known limitation: within a batch the time grid differs slightly between simulations (by a few ps
    # after a change in output cadence); DATA_LOCATIONS holds the first simulation's times.
    times = np.asarray(I_list[0].output['stats']['t'])
    for key in I_list[0].output['stats']:
        if key == 't':
            continue
        stat_data = batch_array([np.asarray(I.output['stats'][key]) for I in I_list], batch_dims, same=np.array_equal)
        D.add_observable(batch_dims=batch_dims, num_feature_dims=0, location=times, data=stat_data, attrs={},
                         data_name=key, units=output_unit_list.get(key, "unitless"), location_units='s',
                         location_group='multi_location_data_impact', read_only=True)
    
    # Verify consistency across all simulations in the batch
    # Assert all data_dicts have the same keys (all simulations should vary the same parameters)
    if len(data_dicts) > 1:
        first_keys = set(data_dicts[0].keys())
        for idx, data_dict in enumerate(data_dicts[1:], start=1):
            assert set(data_dict.keys()) == first_keys, \
                f"data_dicts[{idx}] has different keys than data_dicts[0]"

    # Combine input parameters from all simulations into arrays
    # Combine each parameter key into arrays (one value per simulation)
    master_dict = {}
    for key in data_dicts[0].keys():
        master_dict[key] = np.array([data_dict[key] for data_dict in data_dicts])
    
    # Add scalar input parameters as observables with read_only=False (these are inputs)
    scalar_inputs = {}
    for col in master_dict:
        # Determine units based on suffix match with unit_list keys
        units = ""
        for key, val in unit_list.items():
            if col.endswith(key):
                units = val
                break
        if not units:  # If still None or blank, set default
            units = "unitless"
        scalar_inputs[col] = {
            "name": col,  # Full parameter name (e.g. 'CQ10121:b1_gradient') plays the role of the PV
            "value": master_dict[col],
            "location": col.split(':')[0],  # Use element name as location
            "units": units
        }
        
        # One value per simulation; stored once (shape (1,)) if identical across the batch
        scalar_data = batch_array(list(master_dict[col]), batch_dims, same=np.array_equal)
        
        # Add as observable with read_only=False to indicate it's a settable input parameter
        D.add_observable(batch_dims=batch_dims, num_feature_dims=0, location=scalar_inputs[col]['location'], data=scalar_data, data_name=scalar_inputs[col]['name'], units=scalar_inputs[col]['units'], location_primary=True, read_only=False)
    
    # Save the complete data point to HDF5 file
    os.makedirs(output_dir, exist_ok=True)
    D.saveHDF5(output_dir)
    
    # Extract summary data and append to summary table for cross-simulation analysis
    # Convert numpy types to Python native types for YAML compatibility
    entry = {}
    for key, value in D.summary.summary.items():
        if isinstance(value, np.ndarray):
            entry[key] = value.tolist()
        elif isinstance(value, (np.integer, np.floating)):
            entry[key] = value.item()
        elif isinstance(value, list):
            # Convert any numpy types in list
            entry[key] = [v.item() if isinstance(v, (np.integer, np.floating)) else v for v in value]
        else:
            entry[key] = value
    summary_table.append(entry)
    
    return D, summary_table

def main():
    """
    Main execution function for processing FACET-II Impact-T simulation data.
    
    This function:
    1. Parses command-line arguments for input/output directories
    2. Discovers all .h5 simulation archive files in the input directory
    3. For each simulation archive:
       - Loads Impact-T simulation data and template configuration
       - Compares lattice elements to identify parameter variations
       - Extracts particle distributions and simulation statistics
       - Creates a SimulatedDataPoint2 object with all observables and metadata
       - Saves to standardized HDF5 format
    4. Creates summary_table.yaml with key parameters and statistics from all simulations
    5. Optionally combines all processed files into a single HDF5 file:
       - Uses combine_files() to merge individual simulation files
       - Moves combined file to output directory
       - Removes individual files to save space
    
    Command-line Arguments:
        --input_dir: Directory containing Impact .h5 archive files
                    Default: './examples/data/input/FACET-II_Simulation_Data/'
        --output_dir: Directory for output HDF5 files and summary
                     Default: './examples/data/output/FACET-II_Simulation_Example/'
        --lattice_dir: Directory containing lattice configuration files
                      Default: './examples/data/input/FACET-II_Simulation_Data/Lattice_Files/'
        --Combine_Files: Combine processed files into single file ('True'/'False')
                        Default: 'True'
    
    Output Files:
        - Individual HDF5 files: <output_dir>/<ID>.h5 (if Combine_Files=False)
        - summary_table.yaml: Summary statistics and parameters from all simulations
        - <example_name>_v<version>.h5: Single merged file (if Combine_Files=True)
          where <version> is the Data_Standard_Version from the data files
    """
    args = parse_args()
    
    # Load the list of simulation archive filenames from YAML
    impact_filenames = {'impact_archive': [os.path.join(args.input_dir, fname) for fname in os.listdir(args.input_dir) if fname.endswith('.h5')]}

    
    # Discover all Impact simulation archive files (.h5) in the input directory
    impact_filenames = {
        'impact_archive': [
            os.path.join(args.input_dir, fname) 
            for fname in os.listdir(args.input_dir) 
            if fname.endswith('.h5')
        ]
    }
    summary_table = []
    
    num_files = len(impact_filenames['impact_archive'])
    num_individual = min(5, num_files)  # Process first 5 files individually (or all if fewer than 5)
    
    # Process each simulation archive file individually
    for i in range(num_individual):
        print(f"Processing file {i+1}/{num_files}: {impact_filenames['impact_archive'][i]}")

        # Load the Impact simulation archive
        I = impact.Impact()
        I.load_archive(impact_filenames['impact_archive'][i])

        # Load template YAML configuration for comparison
        I_orig = impact.Impact.from_yaml(os.path.join(args.lattice_dir, 'ImpactT.yaml'))

        # Convert lattice lists to dictionaries keyed by element name for comparison
        lattice_I_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I.input['lattice'])}
        lattice_I_orig_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I_orig.input['lattice'])}

        # Compare simulation to template and extract parameter differences
        diff_dict, data_dict = lattice_comparison(lattice_I_dict, lattice_I_orig_dict, I, I_orig)
        
        # Extract run metadata
        run_info = extract_run_info(I)

        # Generate the Impact input file and the field maps used by this simulation
        input_contents, fieldmap_contents = extract_input_file_contents(I)

        # Load all lattice configuration files from the lattice directory; field maps come from the simulation
        rfdata_contents = load_lattice_file_contents(args.lattice_dir)
        rfdata_contents.update(fieldmap_contents)

        # Create standardized data point and save to HDF5
        D, summary_table = add_datapoints(
            batch_dims=(),  # No batching (single simulation per file) 
            I_list=[I], 
            data_dicts=[data_dict], 
            run_info=run_info, 
            input_contents=input_contents, 
            rfdata_contents=rfdata_contents, 
            output_unit_list=output_unit_list, 
            unit_list=unit_list,
            summary_table=summary_table,
            output_dir=args.output_dir
        )


    # Batch processing of remaining files (if more than 5 files available)
    if num_files > num_individual:
        I_list = []
        data_dicts = []
        for i in range(num_individual, num_files):
            print(f"Processing file {i+1}/{num_files}: {impact_filenames['impact_archive'][i]}")
            I = impact.Impact()
            I.load_archive(impact_filenames['impact_archive'][i])
            I_orig = impact.Impact.from_yaml(os.path.join(args.lattice_dir, 'ImpactT.yaml'))

            lattice_I_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I.input['lattice'])}
            lattice_I_orig_dict = {elem.get('name', f'idx_{i}'): elem for i, elem in enumerate(I_orig.input['lattice'])}

            diff_dict, data_dict = lattice_comparison(lattice_I_dict, lattice_I_orig_dict, I, I_orig)
            
            I_list.append(I)
            data_dicts.append(data_dict)
        
        # Get run_info and file contents from first file in batch (These are the same for all files)
        run_info = extract_run_info(I_list[0])
        input_contents, fieldmap_contents = extract_input_file_contents(I_list[0])
        rfdata_contents = load_lattice_file_contents(args.lattice_dir)
        rfdata_contents.update(fieldmap_contents)

        D, summary_table = add_datapoints(
            batch_dims=(num_files - num_individual,),  # Batch size is remaining files
            I_list=I_list, 
            data_dicts=data_dicts, 
            run_info=run_info, 
            input_contents=input_contents, 
            rfdata_contents=rfdata_contents, 
            output_unit_list=output_unit_list, 
            unit_list=unit_list,
            summary_table=summary_table,
            output_dir=args.output_dir
        )
        
    print(f"Processing complete.")

    # Combine files into a single HDF5 file
    if args.Combine_Files.lower() == 'true':
        print("Combining processed files into a single HDF5 file...")
        
        # Create combined file in output directory
        combined_path = os.path.join(args.output_dir, OUTPUT_FILENAME)
        actual_combined_path = combine_files(args.output_dir, combined_path, validate=True)
        
        print(f"Combined file created at {actual_combined_path}")
    
if __name__ == '__main__':
    main()