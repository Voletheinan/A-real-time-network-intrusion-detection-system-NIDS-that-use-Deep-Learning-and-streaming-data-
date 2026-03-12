// [GET] /admin/attack-simulation
module.exports.index = async (req, res) => {
    res.render('admin/pages/attack-simulation', {
        title: 'Attack Simulation',
        currentRoute: 'attack-simulation'
    });
};
